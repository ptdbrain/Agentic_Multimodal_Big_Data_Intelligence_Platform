"""Basic descriptive analysis from a single read-only warehouse snapshot."""

import pandas as pd
import plotly.express as px
import streamlit as st
from analytics.basic import build_basic_report, source_groups
from dashboard import ui
from dashboard.experience import options

ui.setup_page("Phân tích cơ bản", "So sánh thương hiệu, ngành hàng, nhà bán và xem lịch sử giá.", "basic")
with ui.warehouse() as db:
    products = db.read_table("products")
    reviews = db.read_table("reviews")
    prices = db.read_table("price_daily_stats")
if products.empty:
    ui.empty_state(
        "Chưa có dữ liệu để phân tích",
        "Mở Nguồn dữ liệu ở thanh bên trái rồi chọn một loại dữ liệu khác.",
    )
    st.stop()
with ui.card("1"):
    groups = source_groups(products, reviews, prices)
    source = (
        st.selectbox("Nhóm nguồn", groups, key="basic_source", format_func=lambda x: ui.SOURCE_GROUPS.get(x, x))
        if len(groups) > 1
        else groups[0]
    )
    scope = products.loc[
        products.get("source_group", pd.Series(index=products.index, dtype=object))
        .fillna("unverified")
        .replace("", "unverified")
        .eq(source)
    ]
    left, right, third = st.columns(3)
    brands = left.multiselect("Thương hiệu", options(scope, "brand"), placeholder="Tất cả", key="basic_brands")
    categories = right.multiselect("Danh mục", options(scope, "category"), placeholder="Tất cả", key="basic_categories")
    sellers = third.multiselect("Nhà bán", options(scope, "seller"), placeholder="Tất cả", key="basic_sellers")
    dates = []
    for frame, column in ((reviews, "review_date"), (prices, "date")):
        if column in frame:
            frame = frame.loc[
                frame.get("source_group", pd.Series(index=frame.index, dtype=object))
                .fillna("unverified")
                .replace("", "unverified")
                .eq(source)
            ]
            dates.extend(
                pd.to_datetime(frame[column], errors="coerce", utc=True, format="mixed").dropna().dt.date.tolist()
            )
    bounded = st.checkbox("Lọc theo khoảng thời gian", key="basic_date_filter", disabled=not dates)
    start = end = None
    if bounded and dates:
        selected = st.date_input("Khoảng ngày quan sát (UTC)", value=(min(dates), max(dates)), key="basic_dates")
        if len(selected) != 2:
            st.info("Chọn đủ ngày bắt đầu và kết thúc.")
            st.stop()
        start, end = selected
try:
    report = build_basic_report(
        products,
        reviews,
        prices,
        source_group=source,
        brands=brands,
        categories=categories,
        sellers=sellers,
        start_date=start,
        end_date=end,
    )
except ValueError as error:
    st.error(str(error))
    st.stop()
summary = report.summary
ui.metrics(
    [
        ("Sản phẩm", ui.number(summary["products"]), "Khớp bộ lọc"),
        ("Đánh giá đã thu", ui.number(summary["reviews"]), "Khớp bộ lọc"),
        ("Điểm trung bình", ui.number(summary["avg_rating"], 2), f"{ui.number(summary['valid_ratings'])} mẫu điểm hợp lệ"),
        (
            "Đánh giá 4–5 sao",
            f"{ui.number(summary['positive_ratio'] * 100, 1)}%" if summary["positive_ratio"] is not None else "Chưa có dữ liệu",
            "Trên tổng số đánh giá có điểm",
        ),
    ]
)
comparison_tab, price_tab = st.tabs(["So sánh", "Lịch sử giá"])
with comparison_tab:
    with ui.card("3"):
        by, measure = st.columns(2)
        dimension = by.selectbox(
            "So sánh theo",
            ["brand", "category", "seller"],
            format_func=lambda v: {"brand": "Thương hiệu", "category": "Danh mục", "seller": "Nhà bán"}[v],
            key="basic_dimension",
        )
        comparison = {"brand": report.brands, "category": report.categories, "seller": report.sellers}[dimension]
        if dimension == "seller":
            st.caption("Nhóm theo nhà bán trong danh mục hiện tại. Điểm thu được phản ánh đánh giá sản phẩm.")
        if comparison.empty:
            ui.empty_state("Không có sản phẩm phù hợp", "Thay đổi bộ lọc để xem thống kê.")
        else:
            metric = measure.selectbox(
                "Chỉ số",
                ["product_count", "rating_sample_size", "avg_rating"],
                format_func=lambda v: {
                    "product_count": "Số sản phẩm",
                    "rating_sample_size": "Số đánh giá có điểm hợp lệ",
                    "avg_rating": "Điểm trung bình",
                }[v],
                key="basic_comparison_metric",
            )
            ui.chart(
                px.bar(
                    comparison,
                    x=dimension,
                    y=metric,
                    labels={dimension: "", metric: ui.TABLE_LABELS[metric]},
                    color_discrete_sequence=ui.COLORS,
                )
            )
            ui.table(comparison)
            ui.download(comparison, "so-sanh-co-ban.csv")
    with ui.card("4"):
        st.subheader("Mức giá")
        if report.catalog_prices.empty:
            ui.empty_state("Chưa có giá và đơn vị hợp lệ", "Cần sản phẩm có giá và đơn vị tiền tệ.")
        else:
            ui.table(report.catalog_prices)
            ui.download(report.catalog_prices, "thong-ke-gia-danh-muc.csv")
    with ui.card("5"):
        st.subheader("Sản phẩm được chấm điểm cao")
        minimum = st.number_input("Có ít nhất bao nhiêu đánh giá", min_value=1, value=3, step=1, key="basic_minimum")
        ranked = report.rankings(int(minimum))
        if ranked.empty:
            ui.empty_state("Chưa đủ mẫu để xếp hạng", "Giảm số mẫu tối thiểu hoặc chờ thêm đánh giá.")
        else:
            ranked = ranked[
                [
                    "product_id",
                    *[c for c in ("product_name", "brand", "category", "currency", "price") if c in ranked],
                    "avg_rating",
                    "rating_sample_size",
                ]
            ]
            ui.table(
                ranked,
                ["product_name", "brand", "category", "price", "currency", "avg_rating", "rating_sample_size"],
                detail=["product_id"],
            )
            ui.download(ranked, "xep-hang-trong-mau.csv")
with price_tab:
    if not report.price_changes.empty:
        with ui.card("8"):
            st.subheader("Bao nhiêu sản phẩm tăng hoặc giảm giá?")
            st.caption("So giá của ngày đầu với ngày cuối.")
            movements = report.price_movements()
            for _, row in movements.iterrows():
                total = max(row["price_up"] + row["price_down"] + row["same_endpoints"] + row["one_day_only"], 1)
                st.markdown(
                    "".join(
                        ui.bar_row_html(icon, f"{label} ({row['currency']})", ui.number(row[column]), row[column] / total)
                        for column, label, icon in (
                            ("price_up", "Tăng giá", "trending_up"),
                            ("price_down", "Giảm giá", "trending_down"),
                            ("same_endpoints", "Giá đầu và cuối bằng nhau", "trending_flat"),
                            ("one_day_only", "Chỉ có giá của một ngày", "event"),
                        )
                        if row[column]
                    ),
                    unsafe_allow_html=True,
                )
            ui.download(movements, "so-san-pham-bien-dong-gia.csv")
    with ui.card("9"):
        st.subheader("Lịch sử giá của một sản phẩm")
        if report.price_daily.empty:
            ui.empty_state("Chưa có lịch sử giá hợp lệ", "Giá danh mục hiện tại không được dùng để tạo lịch sử.")
        else:
            changes = report.price_changes
            available = options(report.price_daily, "product_id")
            product = st.selectbox(
                "Sản phẩm",
                available,
                key="basic_price_product",
                format_func=lambda key: (
                    str(scope.loc[scope["product_id"].astype(str).eq(key), "product_name"].iloc[0])
                    if "product_name" in scope and scope["product_id"].astype(str).eq(key).any()
                    else key
                ),
            )
            history = report.price_daily.loc[report.price_daily["product_id"].astype(str).eq(product)]
            ui.chart(
                px.line(
                    history,
                    x="date",
                    y="avg_price",
                    facet_row="currency",
                    markers=True,
                    labels={"date": "Ngày", "avg_price": "Giá", "currency": "Tiền tệ"},
                    color_discrete_sequence=ui.COLORS,
                ).update_yaxes(matches=None),
                date_format=ui.time_buckets(history["date"])[1],
            )
            ui.table(
                history[
                    [
                        "date",
                        "currency",
                        "avg_price",
                        *[c for c in ("min_price", "max_price", "data_points") if c in history],
                    ]
                ]
            )
            selected_changes = changes.loc[changes["product_id"].astype(str).eq(product)]
            ui.table(selected_changes)
            ui.download(selected_changes, "bien-dong-gia-co-ban.csv")
            ui.download(history, "lich-su-gia-san-pham.csv")
with st.expander("Cách tính và dữ liệu còn thiếu"):
    st.write(
        "Biến động giá là chênh lệch phần trăm giữa giá ngày cuối và ngày đầu có dữ liệu, tính riêng từng loại tiền. Ngày thiếu dữ liệu được để trống."
    )
    st.write(
        "Các chỉ số là thống kê mô tả trên kho đang kết nối và nhóm nguồn đã chọn. Kết quả mô tả mẫu đã thu thập, không đại diện doanh số hoặc toàn bộ thị trường."
    )
    st.write(
        "Tỷ lệ điểm thấp (1–2 sao): "
        + (f"{ui.number(summary['negative_ratio'] * 100, 1)}%" if summary["negative_ratio"] is not None else "Chưa có dữ liệu")
    )
    st.write(
        f"{ui.number(report.coverage['invalid_ratings'])} điểm thiếu/không hợp lệ trong kết quả; {ui.number(report.coverage['undated_reviews'])} đánh giá thiếu ngày trước khi áp dụng bộ lọc thời gian."
    )
    st.write(
        f"{ui.number(report.coverage['undated_prices'])} dòng lịch sử giá thiếu ngày trước bộ lọc; các dòng này không tham gia biểu đồ hoặc biến động giá."
    )
    st.write(
        f"{ui.number(report.coverage['unmatched_reviews'])} đánh giá không khớp danh mục nguồn; {ui.number(report.coverage['excluded_price_rows'])} dòng giá không dùng được trong khoảng chọn; {ui.number(report.coverage['catalog_price_excluded'])} giá danh mục thiếu giá/đơn vị hợp lệ."
    )
    if summary["products"]:
        rated = report.coverage["rated_products"]
        total = summary["products"]
        st.write(f"**{rated}/{total} sản phẩm** có đánh giá hợp lệ trong bộ lọc hiện tại.")
        seller_known = report.coverage["catalog_seller_known"]
        st.write(f"**{seller_known}/{total} sản phẩm** có thông tin nhà bán trong danh mục hiện tại.")
        if rated > 3:
            top = report.coverage["top_three_ratings"]
            samples = summary["valid_ratings"]
            st.write(f"Ba sản phẩm có nhiều điểm nhất đóng góp **{top}/{samples} lượt chấm điểm "
                     f"({top / samples:.1%})** vào điểm trung bình.")
        comparable = report.coverage["price_comparable_products"]
        st.write(f"**{comparable}/{total} sản phẩm** có ít nhất hai ngày quan sát giá trong cùng tiền tệ để so sánh.")
