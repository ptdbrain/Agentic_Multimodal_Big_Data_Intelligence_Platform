"""Shared visual language and accessible Streamlit controls."""

from base64 import b64encode
from contextlib import contextmanager
from html import escape
import os
from pathlib import Path
import pandas as pd
import streamlit as st

# Validated for color-blind separation on the dark card color; keep the order.
COLORS = ["#338ced", "#e76624", "#00a888", "#d28e05", "#e24d8b", "#0aac23", "#9887ef", "#eb6263"]
PLATFORM_COLORS = {"TIKI": COLORS[0], "SHOPEE": COLORS[1], "LAZADA": COLORS[2]}
SCOPES = {
    "real": "Dữ liệu thật",
    "simulation": "Dữ liệu mô phỏng",
    "unverified": "Chưa kiểm chứng",
    "all": "Tất cả nguồn",
}
SOURCE_GROUPS = {
    "marketplace": "Dữ liệu thật",
    "web_content": "Dữ liệu thật",
    "simulation": "Dữ liệu mô phỏng",
    "unverified": "Chưa kiểm chứng",
}
# Friendlier names for the shipped datasets; any other dataset keeps its registry label.
DATASET_LABELS = {
    "tiki": "Sản phẩm Tiki",
    "web": "Bài viết từ các trang web",
    "simulation": "Mô phỏng cơ bản",
    "learning-sim2": "Mô phỏng học tập",
    "sim-marketplace": "Mô phỏng Tiki, Shopee, Lazada",
    "sim-shopping": "Mô phỏng tư vấn mua hàng",
}
ANOMALY_LABELS = {
    "PRICE_ANOMALY": "Giá thay đổi bất thường",
    "PRICE_IQR_OUTLIER": "Giá lệch khỏi mức thường gặp",
    "RATING_DROP": "Điểm đánh giá giảm mạnh",
    "REVIEW_BOMBING": "Đánh giá thấp dồn dập",
    "REVIEW_BURST": "Đánh giá tăng đột biến",
    "ML_ISOLATION_FOREST": "Nhiều dấu hiệu lạ cùng lúc",
}
VALUE_LABELS = {
    "anomaly_type": ANOMALY_LABELS,
    "event_type": ANOMALY_LABELS,
    "trend_status": {"insufficient_data": "Chưa đủ dữ liệu", "sufficient_data": "Đủ dữ liệu"},
    "state": {"firing": "Đang cảnh báo", "clear": "Đã ổn", "insufficient_data": "Chưa đủ dữ liệu"},
    "source_group": SOURCE_GROUPS,
    "dataset_name": {"products": "Sản phẩm", "reviews": "Đánh giá", "prices": "Giá"},
}
METRIC_ICONS = [
    ("san pham", "shopping_bag"),
    ("canh bao", "notifications"),
    ("tat ca", "notifications"),
    ("diem", "star"),
    ("sao", "star"),
    ("danh gia", "reviews"),
    ("bai", "article"),
    ("gia", "payments"),
    ("hop le", "verified"),
    ("kiem tra", "fact_check"),
    ("trung", "content_copy"),
    ("ngay", "calendar_month"),
]
CATEGORY_ICONS = [
    ("dien thoai", "smartphone"),
    ("laptop", "laptop_mac"),
    ("may tinh bang", "tablet_mac"),
    ("dong ho", "watch"),
    ("tai nghe", "headphones"),
    ("am thanh", "headphones"),
    ("man hinh", "monitor"),
    ("cap", "cable"),
    ("phu kien", "cable"),
]
TABLE_LABELS = {
    "invoice_day": "Ngày trên hóa đơn",
    "transaction_lines": "Dòng giao dịch",
    "cancellations": "Dòng có mã hủy",
    "line_amount": "Giá trị dòng có dấu",
    "product_id": "Mã sản phẩm",
    "product_name": "Sản phẩm",
    "brand": "Thương hiệu",
    "seller": "Nhà bán",
    "category": "Danh mục",
    "subcategory": "Sàn",
    "platform": "Sàn",
    "advice": "Lời khuyên",
    "price": "Giá",
    "product_count": "Số sản phẩm",
    "common_products": "Giữ trong mẫu",
    "entered_products": "Vào mẫu",
    "exited_products": "Rời mẫu",
    "price_sample_size": "Số mẫu giá",
    "avg_price": "Giá trung bình",
    "median_price": "Giá trung vị",
    "min_price": "Giá thấp nhất",
    "max_price": "Giá cao nhất",
    "data_points": "Số quan sát giá",
    "first_date": "Ngày đầu quan sát",
    "last_date": "Ngày cuối quan sát",
    "first_daily_avg": "Giá trung bình ngày đầu",
    "last_daily_avg": "Giá trung bình ngày cuối",
    "change_pct": "Thay đổi (%)",
    "price_up": "Tăng giá",
    "price_down": "Giảm giá",
    "same_endpoints": "Cùng giá đầu và cuối",
    "one_day_only": "Chỉ có một ngày",
    "status": "Trạng thái",
    "rolling_avg_rating": "Điểm trung bình trượt",
    "currency": "Tiền tệ",
    "avg_rating": "Điểm trung bình",
    "review_count": "Số đánh giá",
    "catalog_review_count": "Đánh giá trên sàn",
    "rating_sample_size": "Lượt chấm điểm",
    "rating_availability_status": "Trạng thái điểm",
    "source_name": "Nguồn",
    "source_group": "Nhóm nguồn",
    "source_url": "Liên kết nguồn",
    "acquisition_method": "Cách thu thập",
    "collected_at": "Thu thập lúc",
    "review_id": "Mã đánh giá",
    "rating": "Điểm",
    "review_title": "Tiêu đề",
    "review_text": "Nội dung",
    "review_date": "Ngày đánh giá",
    "verified_purchase": "Mua hàng xác minh",
    "article_id": "Mã bài viết",
    "article_count": "Số bài",
    "article_share_pct": "Tỷ trọng (%)",
    "dated_articles": "Bài có ngày xuất bản",
    "title": "Tiêu đề",
    "body": "Nội dung",
    "published_at": "Xuất bản lúc",
    "event_id": "Mã sự kiện",
    "entity_id": "Mã sản phẩm",
    "anomaly_type": "Loại cảnh báo",
    "score": "Độ lệch",
    "timestamp": "Thời điểm",
    "observed_days": "Ngày có quan sát",
    "missing_days": "Ngày thiếu dữ liệu",
    "baseline_start": "Bắt đầu cửa sổ",
    "baseline_end": "Kết thúc cửa sổ",
    "trend_status": "Trạng thái xu hướng",
    "rolling_rating_sample_size": "Mẫu điểm trong cửa sổ",
    "description": "Mô tả",
    "date": "Ngày",
    "dataset_name": "Tập dữ liệu",
    "records_received": "Đầu vào",
    "records_valid": "Hợp lệ",
    "records_invalid": "Không hợp lệ",
    "records_quarantined": "Đã tách riêng",
    "records_duplicate": "Trùng lặp",
    "dq_score": "Chất lượng (%)",
    "run_id": "Lượt xử lý",
    "repeat_count": "Số lần",
    "state": "Tình trạng",
    "event_type": "Loại cảnh báo",
    "updated_at": "Cập nhật lúc",
    "window_start": "Từ",
    "window_end": "Đến",
    "window_status": "Tình trạng",
    "negative_count": "Đánh giá thấp",
    "positive_count": "Đánh giá cao",
    "generation": "Phiên dữ liệu",
    "revision": "Lần cập nhật",
    "batch_id": "Lượt xử lý",
    "source": "Nguồn",
    "data_quality_status": "Chất lượng dữ liệu",
    "baseline_sample_size": "Số mẫu so sánh",
    "baseline_sample_unit": "Đơn vị mẫu",
    "baseline_method": "Cách so sánh",
    "current_sample_size": "Số mẫu hiện tại",
    "records_missing": "Thiếu thông tin",
    "rule_name": "Tiêu chí",
    "pass_rate": "Tỷ lệ đạt",
    "entity_kind": "Loại nội dung",
    "attempts": "Số lần thử",
    "error_kind": "Lỗi",
}


def _icon_for(text, icons, fallback) -> str:
    from dashboard.experience import search_text

    words = f" {search_text(text)} "
    return next((icon for name, icon in icons if f" {name} " in words), fallback)


def platform_name(row_id, subcategory=None, source=None) -> str | None:
    """Marketplace named by any of the three fields, or None when none of them says."""
    combined = f"{row_id} {subcategory} {source}".upper()
    return next((name for name in PLATFORM_COLORS if name in combined), None)


def category_icon(category) -> str:
    return _icon_for(category, CATEGORY_ICONS, "inventory_2")


def number(value, digits=0):
    """Vietnamese separators: 14.520 and 4,36."""
    if value is None or pd.isna(value):
        return "Chưa có dữ liệu"
    return f"{value:,.{digits}f}".translate(str.maketrans(",.", ".,"))


def day(value) -> str | None:
    parsed = pd.to_datetime(value, utc=True, errors="coerce")
    return None if pd.isna(parsed) else parsed.strftime("%d/%m/%Y")


def time_buckets(dates):
    """Bucket dates by day, or by month once they span over four months; also return the axis format and unit name."""
    parsed = pd.to_datetime(dates, utc=True, errors="coerce").dt.tz_localize(None)
    if (parsed.max() - parsed.min()).days > 120:
        return parsed.dt.to_period("M").dt.to_timestamp(), "%m/%Y", "tháng"
    return parsed.dt.floor("D"), "%d/%m", "ngày"


def format_bytes(value: int | float | None) -> str:
    val = 0.0 if value is None or pd.isna(value) else float(max(0.0, value))
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if val < 1024.0:
            return f"{number(val, 1)} {unit}"
        val /= 1024.0
    return f"{number(val, 1)} PB"


def icon_html(name) -> str:
    return f'<span class="ms" aria-hidden="true">{escape(str(name))}</span>'


def sparkline_html(values, color=COLORS[0], css="kpi-spark", label="Diễn biến theo thời gian") -> str:
    """Tiny trend picture. Missing values are skipped, never drawn as zero."""
    points = [(i, float(v)) for i, v in enumerate(values) if v is not None and not pd.isna(v)]
    if len(points) < 2:
        return ""
    low, high = min(v for _, v in points), max(v for _, v in points)
    span, last = (high - low) or 1, points[-1][0] or 1
    line = " ".join(f"{i / last * 200:.1f},{36 - (v - low) / span * 30:.1f}" for i, v in points)
    start = f"{points[0][0] / last * 200:.1f}"
    svg = (
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 200 40" preserveAspectRatio="none">'
        f'<linearGradient id="g" x2="0" y2="1"><stop stop-color="{color}" stop-opacity=".45"/>'
        f'<stop offset="1" stop-color="{color}" stop-opacity="0"/></linearGradient>'
        f'<polygon points="{start},40 {line} 200,40" fill="url(#g)"/><polyline points="{line}" fill="none" '
        f'stroke="{color}" stroke-width="2" stroke-linejoin="round" vector-effect="non-scaling-stroke"/></svg>'
    )
    return f'<img class="{css}" alt="{escape(label)}" src="data:image/svg+xml;base64,{b64encode(svg.encode()).decode()}">'


def metric_html(title, value, note=None, tone=None, accent=0, delta=None, visual=""):
    """`visual` is trusted HTML from our own helpers (sparkline or split bar)."""
    words = "" if any(c.isdigit() for c in str(value)) and len(str(value)) < 16 else " words"
    chip = f'<span class="kpi-delta">{escape(str(delta))}</span>' if delta else ""
    return (
        f'<div class="kpi-card accent-{accent % 4} tone-{"rose" if tone == "rose" else "plain"}"><div class="kpi-top">'
        + icon_html(_icon_for(title, METRIC_ICONS, "insights"))
        + f'<span class="kpi-label">{escape(str(title))}</span></div><div class="kpi-value{words}">'
        + escape(str(value))
        + "</div>"
        + (f'<div class="kpi-note">{chip}{escape(str(note or ""))}</div>' if note is not None or chip else "")
        + visual
        + "</div>"
    )


def metric(title, value, note=None, tone=None, **extra):
    st.markdown(metric_html(title, value, note, tone=tone, **extra), unsafe_allow_html=True)


def metrics(items):
    """One row of (title, value, note[, tone[, {delta, visual}]]) summary numbers."""
    for index, (column, item) in enumerate(zip(st.columns(len(items)), items)):
        extra = item[4] if len(item) > 4 else {}
        with column:
            metric(*item[:4], accent=index, **extra)


def card(name):
    return st.container(border=True, key=f"card-{name}", height="stretch")


def item_row_html(icon, title, subtitle, tag=None) -> str:
    return (
        f'<div class="item-row"><span class="item-icon">{icon_html(icon)}</span><div class="item-main">'
        f'<div class="item-title">{escape(str(title))}</div><div class="item-sub">{escape(str(subtitle))}</div></div>'
        + (f'<span class="item-tag">{escape(str(tag))}</span>' if tag else "")
        + "</div>"
    )


def bar_row_html(icon, title, value, share, quote="") -> str:
    """`share` is the value divided by the largest value shown, 0 to 1."""
    width = min(100.0, max(0.0, float(share) * 100.0))
    return (
        f'<div class="item-row"><span class="item-icon">{icon_html(icon)}</span><div class="item-main">'
        f'<div class="bar-head"><span class="item-title">{escape(str(title))}</span><span>{escape(str(value))}</span></div>'
        f'<div class="bar-track"><div class="bar-fill" style="width:{width:.1f}%"></div></div>'
        + (f'<div class="item-sub bar-quote">“{escape(str(quote))}”</div>' if quote else "")
        + "</div></div>"
    )


def product_grid_html(products, tag="") -> str:
    """Product cards; unknown price, rating or marketplace is never made up. `tag` is trusted HTML shown on each card."""
    cards, scored = [], "avg_rating" in products
    for row in products.to_dict("records"):
        price, rating, reviews = (pd.to_numeric(row.get(n), errors="coerce") for n in ("price", "avg_rating", "review_count"))
        currency = row.get("currency")
        known = pd.notna(price) and price > 0 and pd.notna(currency) and str(currency).strip()
        meta = " · ".join(str(row[n]) for n in ("brand", "category") if pd.notna(row.get(n)) and str(row[n]).strip())
        stars = f'<b class="stars">★</b> {number(rating, 2)}' if pd.notna(rating) else "Chưa có điểm"
        count = f"{number(reviews)} đánh giá" if pd.notna(reviews) else ""
        name, link = escape(str(row.get("product_name") or row.get("product_id"))), str(row.get("source_url") or "")
        # Simulated products have no real page to open
        if row.get("source_group") == "marketplace" and link.startswith(("https://", "http://")):
            name = f'<a href="{escape(link)}" target="_blank" rel="noopener noreferrer">{name}</a>'
        shop = platform_name(row.get("product_id"), row.get("subcategory"), row.get("source_name"))
        shop = f'<span class="product-shop"><i style="background:{PLATFORM_COLORS[shop]}"></i>{shop.title()}</span>' if shop else ""
        foot = f'<div class="product-foot"><span>{stars}</span><span>{count}</span></div>' if scored else ""
        cards.append(
            f'<div class="product"><span class="product-art">{icon_html(category_icon(row.get("category")))}{shop}{tag}</span>'
            f'<div class="item-sub">{escape(meta)}</div>'
            f'<div class="product-name">{name}</div>'
            f'<div class="product-price">{f"{number(price)} {escape(str(currency))}" if known else "Chưa rõ giá"}</div>{foot}</div>'
        )
    return f'<div class="product-grid">{"".join(cards)}</div>'


def pipeline_stepper_html(steps: list[dict]) -> str:
    return (
        '<div class="pipeline-stepper">'
        + "".join(
            f'<div class="ps-item"><div class="ps-title">{index}. {escape(str(step["title"]))}</div>'
            f'<div class="ps-badge">{escape(str(step["badge"]))}</div>'
            f'<div class="ps-sub">{escape(str(step["subtitle"]))}</div></div>'
            for index, step in enumerate(steps, 1)
        )
        + "</div>"
    )


def pipeline_stepper(steps: list[dict]) -> None:
    st.markdown(pipeline_stepper_html(steps), unsafe_allow_html=True)


def setup_page(title, description, key, aside=False):
    """Draw the page header. With `aside`, return an empty column beside the title for the page to fill."""
    from dashboard.navigation import page_groups

    st.set_page_config(page_title=title + " · SentinelAI", page_icon=":material/monitoring:", layout="wide")
    css = (Path(__file__).parent / "assets/theme.css").read_text(encoding="utf-8")
    st.markdown("<style>" + css + "</style>", unsafe_allow_html=True)
    sidebar(key)
    icon = next((page.icon for _, pages in page_groups() for name, page in pages if name == key), "")
    holder, extra = st.columns([1.8, 1], vertical_alignment="center") if aside else (st.container(), None)
    with holder, st.container(horizontal=True, vertical_alignment="center", key="page-head"):
        name = icon.removeprefix(":material/").removesuffix(":") or "monitoring"
        st.markdown(f'<div class="page-icon">{icon_html(name)}</div>', unsafe_allow_html=True, width="content")
        with st.container(key="page-title"):
            st.title(title, anchor=False)
            st.markdown(f'<div class="page-description">{escape(description)}</div>', unsafe_allow_html=True)
    return extra


def source_line(group, label, as_of=None, detail=""):
    """Say plainly whether the data is real or simulated, and how recent it is."""
    shown = day(as_of)
    st.markdown(
        f'<div class="source-line" title="{escape(str(detail))}"><span class="badge {escape(str(group))}">'
        + escape(str(label))
        + "</span>"
        + (f"<span>Cập nhật đến {shown}</span>" if shown else "<span>Chưa rõ ngày cập nhật</span>")
        + "</div>",
        unsafe_allow_html=True,
    )


def sidebar(current):
    from dashboard.navigation import page_groups

    st.sidebar.markdown('<div class="brand">' + icon_html("monitoring") + "SentinelAI</div>", unsafe_allow_html=True)
    for group, pages in page_groups():
        holder = (
            st.sidebar.expander(group, expanded=current in {key for key, _ in pages}) if group else st.sidebar.container()
        )
        with holder:
            for key, page in pages:
                with st.container(key="nav-current") if key == current else st.container():
                    st.page_link(page, label=page.title, icon=page.icon, width="stretch")
    with st.sidebar.expander("Nguồn dữ liệu", icon=":material/database:"):
        source_controls()


def source_controls():
    default = os.environ.get("DASHBOARD_DATA_SCOPE", "real")
    if default not in SCOPES:
        raise ValueError("Unknown DASHBOARD_DATA_SCOPE")
    scope = st.selectbox(
        "Loại dữ liệu",
        list(SCOPES),
        index=list(SCOPES).index(st.session_state.get("_selected_scope", default)),
        format_func=SCOPES.get,
        key="dashboard_data_scope",
        help="Dữ liệu thật được thu từ các trang web. Dữ liệu mô phỏng do hệ thống tạo ra để thử nghiệm.",
    )
    st.session_state["_selected_scope"] = scope
    registry_path = os.environ.get("SERVING_DATASETS_CONFIG")
    if registry_path:
        from dashboard.utils import default_dataset
        from serving.registry import DatasetRegistry

        registry = DatasetRegistry.load(registry_path)
        for kind, key, title in [
            ("commerce", "serving_commerce", "Sản phẩm và đánh giá"),
            ("web", "serving_articles", "Bài viết"),
        ]:
            choices = registry.choices(kind, scope)
            labels = {item.id: DATASET_LABELS.get(item.id, item.label) for item in choices}
            if choices:
                chosen = st.session_state.get(key)
                if chosen not in labels:
                    chosen = st.session_state.get(f"_selected_{key}")
                if chosen not in labels:
                    chosen = default_dataset(list(labels), scope)
                # Set on every run: each page has its own copy of this box, which otherwise starts at the first dataset.
                # Setting the state, not `index`, also makes the browser drop the name from the previous scope.
                st.session_state[key] = chosen
                st.session_state[f"_selected_{key}"] = st.selectbox(
                    title, list(labels), format_func=labels.get, key=key
                )
            else:
                st.session_state.pop(key, None)
                st.caption(title + ": chưa có nguồn thuộc loại này")
    st.button("Làm mới dữ liệu", icon=":material/refresh:", width="stretch")


def _source_line_for(db, kind):
    if not hasattr(db, "context"):
        source_line(db.data_scope, SCOPES.get(db.data_scope, db.data_scope), detail=db.get_active_source_label())
        return
    ref = db.context.resolve("articles" if kind == "web" else "products")
    published = next((item for item in db.publication_metadata() if item["dataset_id"] == ref.id), {})
    source_line(
        ref.source_group,
        SOURCE_GROUPS.get(ref.source_group, ref.source_group),
        published.get("data_as_of"),
        f"{ref.label} · phiên {published.get('generation') or 'chưa xác định'} · đến {published.get('data_as_of')} (UTC)",
    )


@contextmanager
def warehouse(kind="commerce"):
    from dashboard.utils import open_dashboard_db

    try:
        db = open_dashboard_db(kind=kind)
    except ConnectionError as error:
        if "Chưa có nguồn phù hợp" in str(error):
            empty_state(
                "Chưa có bộ dữ liệu trong phạm vi này",
                "Mở Nguồn dữ liệu ở thanh bên trái rồi chọn một loại dữ liệu khác.",
                "database",
            )
        else:
            empty_state(
                "Không thể kết nối dữ liệu",
                "Hãy thử lại sau ít phút: mở Nguồn dữ liệu ở thanh bên trái rồi bấm Làm mới dữ liệu.",
                "cloud_off",
            )
            with st.expander("Chi tiết kỹ thuật"):
                st.code(str(error))
        st.stop()
    try:
        _source_line_for(db, kind)
        with st.spinner("Đang đọc dữ liệu…"):
            yield db
    finally:
        db.close()


def empty_state(title, description, icon="inbox"):
    st.markdown(
        '<div class="empty-state"><div class="empty-icon">'
        + icon_html(icon)
        + '</div><div class="empty-title">'
        + escape(title)
        + '</div><div class="empty-copy">'
        + escape(description)
        + "</div></div>",
        unsafe_allow_html=True,
    )


def chart(figure, height=320, date_format=None):
    """Style and draw a figure; `date_format` is the x-axis tick format for dates."""
    figure.update_layout(
        template="plotly_dark",
        height=height,
        margin=dict(l=8, r=8, t=36, b=8),
        font=dict(family="'Be Vietnam Pro', sans-serif", color="#a9b6ca", size=13),
        colorway=COLORS,
        barcornerradius=4,
        separators=",.",
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        hoverlabel=dict(bgcolor="#0b1220", font_size=13, font_color="#e8edf5", bordercolor="#2a3954"),
        legend=dict(orientation="h", y=1.02, yanchor="bottom", x=0, xanchor="left", title_text=""),
    )
    names = {
        "review_count": "Số đánh giá",
        "rolling_avg_count": "Trung bình 7 ngày",
        "avg_rating": "Điểm trong ngày",
        "rolling_avg_rating": "Điểm trung bình nhiều ngày",
        "positive_count": "Đánh giá cao",
        "negative_count": "Đánh giá thấp",
    }
    for trace in figure.data:
        original = getattr(trace, "name", None)
        if original in names:
            trace.name = names[original]
            if getattr(trace, "hovertemplate", None):
                trace.hovertemplate = trace.hovertemplate.replace(original, names[original])
    figure.for_each_annotation(lambda note: note.update(text=note.text.removeprefix("Tiền tệ=")))
    figure.update_xaxes(showgrid=False, zeroline=False, automargin=True)
    figure.update_yaxes(gridcolor="#24324c", zeroline=False, automargin=True)
    if date_format:
        figure.update_xaxes(tickformat=date_format, hoverformat="%m/%Y" if date_format == "%m/%Y" else "%d/%m/%Y")
    st.plotly_chart(figure, width="stretch", config={"displayModeBar": False, "responsive": True})


def table(frame, columns=None, height=None, detail=()):
    """Show `columns`; `detail` columns stay in the data but start hidden (table menu can show them)."""
    order = None
    if columns is not None:
        order = [c for c in columns if c in frame]
        frame = frame[[*order, *[c for c in detail if c in frame and c not in order]]]
        order = [c for c in order if frame[c].notna().any()]
    frame = frame.copy()
    price_label = TABLE_LABELS["price"]
    if order and {"price", "currency"} <= set(order) and frame["currency"].nunique(dropna=False) == 1:
        price_label = f"Giá ({frame['currency'].iloc[0]})"
        order.remove("currency")
    for name, labels in VALUE_LABELS.items():
        if name in frame:
            frame[name] = frame[name].map(lambda value, labels=labels: labels.get(value, value))
    config = {}
    for name in frame:
        label = price_label if name == "price" else TABLE_LABELS.get(name, name)
        kind = pd.api.types.infer_dtype(frame[name], skipna=True)
        if name == "source_url":
            config[name] = st.column_config.LinkColumn("Trang gốc", display_text="Mở trang gốc")
        elif name in ("avg_rating", "rating", "rolling_avg_rating"):
            config[name] = st.column_config.NumberColumn(label, format="%.2f ★" if name != "rating" else "%g ★")
        elif kind in ("integer", "floating", "decimal", "mixed-integer-float"):
            if kind != "integer":
                frame[name] = pd.to_numeric(frame[name], errors="coerce").round(2)
            config[name] = st.column_config.NumberColumn(label, format="localized")
        elif kind in ("datetime64", "datetime"):
            midnight = frame[name].dropna().map(lambda t: (t.hour, t.minute) == (0, 0)).all()
            config[name] = (
                st.column_config.DateColumn(label, format="DD/MM/YYYY")
                if midnight
                else st.column_config.DatetimeColumn(label, format="DD/MM/YYYY HH:mm")
            )
        elif kind == "date":
            config[name] = st.column_config.DateColumn(label, format="DD/MM/YYYY")
        else:
            config[name] = st.column_config.Column(label)
    kwargs = {"height": height} if height else {}
    st.dataframe(frame, width="stretch", hide_index=True, column_config=config, column_order=order, **kwargs)


def download(frame, filename="du-lieu.csv"):
    from dashboard.experience import csv_download_bytes

    st.download_button("Tải CSV", csv_download_bytes(frame), filename, mime="text/csv", icon=":material/download:")
