"""What the batch pipeline does, how much data passed each step, and when sources are collected."""

import os
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from config.settings import settings
from dashboard import ui
from dashboard.schedule_status import load_schedule_overview, reconcile_pipeline_funnel
from dashboard.utils import filter_source_scope, get_datalake_metrics, selected_dataset_lake
from storage.storage_manager import storage

LAYERS = {
    "bronze": ("inventory", "Bản gốc (Bronze)"),
    "silver": ("cleaning_services", "Đã làm sạch (Silver)"),
    "gold": ("bar_chart", "Đã tổng hợp (Gold)"),
}
JOB_LABELS = {"tiki": "Sản phẩm Tiki", "web": "Bài viết từ các trang web", "simulation": "Dữ liệu mô phỏng"}
JOB_STATES = {"complete": "Hoàn tất", "failed": "Bị lỗi", "partial": "Thu được một phần", "idle": "Chưa chạy", "running": "Đang chạy"}

ui.setup_page("Quy trình xử lý", "Dữ liệu đi qua những bước nào trước khi hiện lên các trang.", "pipeline")
with ui.warehouse() as db:
    quality = db.get_data_quality_metrics()
    scope = db.data_scope

    def count(name):
        return int(db.count_table(name) if hasattr(db, "count_table") else len(db.read_table(name)))

    products_count, reviews_count = count("products"), count("reviews")
    anomaly_count = len(db.get_anomaly_events())
    gold_count = sum(
        count(name)
        for name in ("product_daily_stats", "brand_daily_stats", "category_daily_stats", "price_daily_stats")
    )

try:
    stats = get_datalake_metrics()
except (ConnectionError, RuntimeError, OSError):
    st.error("Chưa đọc được kho lưu trữ. Hãy thử lại sau ít phút.")
    st.stop()
try:
    lake = selected_dataset_lake() if os.environ.get("SERVING_DATASETS_CONFIG") else None
except Exception:
    lake = None
funnel = reconcile_pipeline_funnel(
    quality,
    products_count=products_count,
    reviews_count=reviews_count,
    gold_rows=gold_count,
    anomaly_count=anomaly_count,
    lake=lake,
)
# Without a quality report the intake was never measured, so say so instead of guessing.
measured = not quality.empty

with ui.card("steps"):
    st.subheader("Năm bước xử lý")
    ui.pipeline_stepper(
        [
            {
                "title": "Thu thập",
                "badge": ui.number(funnel["raw_received"] if measured else None),
                "subtitle": "bản ghi sản phẩm, đánh giá và giá được nhận qua Kafka",
            },
            {
                "title": "Lưu bản gốc",
                "badge": ui.number(funnel["bronze_stored"] if measured else None),
                "subtitle": "bản ghi được giữ nguyên để có thể kiểm tra lại",
            },
            {
                "title": "Làm sạch",
                "badge": ui.number(funnel["silver_valid"] if measured else None),
                "subtitle": "bản ghi hợp lệ sau khi Spark sửa định dạng và bỏ trùng",
            },
            {
                "title": "Tổng hợp",
                "badge": ui.number(funnel["gold_rows"]),
                "subtitle": "dòng số liệu theo ngày cho sản phẩm, thương hiệu, ngành hàng và giá",
            },
            {
                "title": "Tìm bất thường",
                "badge": ui.number(funnel["anomaly_count"]),
                "subtitle": "cảnh báo hiện ở trang Cảnh báo",
            },
        ]
    )

with ui.card("flow"):
    st.subheader("Bao nhiêu dữ liệu dùng được")
    latest = quality.sort_values("timestamp") if "timestamp" in quality else quality
    if "dataset_name" in latest:
        latest = latest.groupby("dataset_name", as_index=False).last()
    if not measured:
        ui.empty_state("Chưa có số liệu", "Số liệu sẽ hiện sau lần xử lý đầu tiên.", "conversion_path")
    else:
        names = ui.VALUE_LABELS["dataset_name"]
        flows = []
        for _, row in latest.iterrows():
            valid, invalid, duplicate = (
                pd.to_numeric(row.get(c), errors="coerce") for c in ("records_valid", "records_invalid", "records_duplicate")
            )
            source = names.get(row["dataset_name"], str(row["dataset_name"]))
            flows += [(source, "Dùng được", valid), (source, "Sai định dạng", invalid), (source, "Bị trùng", duplicate)]
        flows.append(("Không đọc được", "Đã tách riêng", funnel["lake_dlq"]))
        flows = [flow for flow in flows if flow[2] > 0]
        nodes = list(dict.fromkeys([f[0] for f in flows] + [f[1] for f in flows]))
        totals = {n: sum(f[2] for f in flows if n in f[:2]) for n in nodes}
        palette = {"Dùng được": ui.COLORS[2], "Sai định dạng": ui.COLORS[1], "Bị trùng": ui.COLORS[3], "Đã tách riêng": ui.COLORS[1]}
        figure = go.Figure(
            go.Sankey(
                node=dict(
                    label=[f"{n}: {ui.number(totals[n])}" for n in nodes],
                    color=[palette.get(n, ui.COLORS[0]) for n in nodes],
                    pad=22,
                    thickness=16,
                    line_width=0,
                    hovertemplate="%{label}<extra></extra>",
                ),
                link=dict(
                    source=[nodes.index(f[0]) for f in flows],
                    target=[nodes.index(f[1]) for f in flows],
                    value=[f[2] for f in flows],
                    color="rgba(51,140,237,0.28)",
                    hovertemplate="%{source.label} → %{target.label}<extra></extra>",
                ),
                textfont=dict(color="#e8edf5", size=13, shadow=", ".join(["0 0 4px #162136"] * 6)),
            )
        )
        ui.chart(figure, 300)

schedule = load_schedule_overview(active_dataset_id=st.session_state.get("serving_commerce"))
left, right = st.columns([1.3, 1])
with left, ui.card("schedule"):
    st.subheader("Lịch thu thập")
    if not schedule["jobs"]:
        ui.empty_state("Chưa đặt lịch", "Dữ liệu được nạp thủ công.", "event_busy")
    else:
        if schedule["scheduler_paused"]:
            st.info("Đang tạm dừng: hơn 36 giờ qua không có lượt thu nào.", icon=":material/pause_circle:")
        if schedule["active_dataset_mode"] == "snapshot":
            st.caption("Nguồn bạn đang xem được nạp một lần, không theo lịch dưới đây.")
        st.markdown(
            "".join(
                ui.item_row_html(
                    "schedule",
                    JOB_LABELS.get(job["id"], job["id"]),
                    f"{job['schedule_vi'].replace('(ICT)', '(giờ Việt Nam)')} · "
                    + (
                        f"lần gần nhất {ui.day(job['last_captured_at'])}, {ui.number(job['latest_input_records'])} bản ghi"
                        if job["last_captured_at"]
                        else "chưa có lượt nào"
                    )
                    + ("" if schedule["scheduler_paused"] else f" · lần tới {job['next_run_local']}"),
                    JOB_STATES.get(job["latest_state"], job["latest_state"]),
                )
                for job in schedule["jobs"]
            ),
            unsafe_allow_html=True,
        )
with right, ui.card("storage"):
    st.subheader("Dung lượng lưu trữ")
    sizes = {layer: stats[layer]["size_bytes"] for layer in LAYERS}
    if not sum(sizes.values()):
        ui.empty_state("Chưa có tệp nào", "Kho sẽ có dữ liệu sau lần thu thập đầu tiên.", "database")
    else:
        st.markdown(
            "".join(
                ui.bar_row_html(
                    icon,
                    label,
                    f"{ui.format_bytes(sizes[layer])} · {ui.number(stats[layer]['files'])} tệp",
                    sizes[layer] / max(sizes.values()),
                )
                for layer, (icon, label) in LAYERS.items()
            ),
            unsafe_allow_html=True,
        )

with st.expander("Xem vài đánh giá ở dạng gốc"):
    try:
        rows = (
            selected_dataset_lake().bronze_reviews(limit=1000)
            if os.environ.get("SERVING_DATASETS_CONFIG")
            else storage.read_bronze_records(settings.kafka.topic_reviews, limit=1000)
        )
    except (ConnectionError, RuntimeError, OSError, ValueError):
        st.warning("Chưa đọc được dữ liệu gốc của nguồn đang chọn.")
        rows = []
    sample = filter_source_scope(pd.DataFrame(rows), scope).head(10) if rows else pd.DataFrame()
    if sample.empty:
        st.info("Chưa có đánh giá nào ở dạng gốc.")
    else:
        ui.table(sample, ["rating", "review_title", "review_text", "review_date"], detail=["review_id", "product_id", "source"])
