"""Committed stream serving, distinct from upstream collection freshness."""

import pandas as pd
import streamlit as st
import plotly.express as px
from dashboard import ui

ui.setup_page(
    "Xử lý trực tuyến",
    "Hệ thống đọc từng đánh giá mới ngay khi được gửi đến, để sớm nhận ra sản phẩm đang bị chê nhiều.",
    "streaming",
)


def local_time(value):
    moment = pd.to_datetime(value, utc=True, errors="coerce")
    return None if pd.isna(moment) else moment.tz_convert("Asia/Ho_Chi_Minh").strftime("%H:%M ngày %d/%m/%Y")


def product_details(db):
    products = db.read_table("products")
    if not {"product_id", "product_name", "category"}.issubset(products):
        return {}, {}
    indexed = products.set_index("product_id")
    return indexed["product_name"].dropna().to_dict(), indexed["category"].map(ui.category_icon).to_dict()


@st.fragment(run_every="10s")
def render():
    with ui.warehouse() as db:
        deployments = db.read_table("stream_deployments")
        names, icons = product_details(db)
        windows = pd.DataFrame()
        current = deployments.loc[deployments["state"].ne("retired")] if not deployments.empty else pd.DataFrame()
        if len(current) == 1:
            dep = current.iloc[0]
            frontier = dep.get("last_batch")
            if not pd.isna(frontier):
                if hasattr(db, "get_stream_windows"):
                    windows = db.get_stream_windows(str(dep["generation"]), int(frontier))
                else:
                    raw_windows = db.read_table("stream_windows")
                    windows = (
                        raw_windows.loc[
                            raw_windows["generation"].eq(dep["generation"]) & raw_windows["batch_id"].le(frontier)
                        ]
                        if not raw_windows.empty
                        else raw_windows
                    )
    if deployments.empty:
        ui.empty_state(
            "Chưa bật xử lý trực tuyến",
            "Nguồn dữ liệu này chỉ được xử lý theo từng đợt. Hãy chọn nguồn khác để xem luồng trực tuyến.",
            "stream",
        )
        return
    if len(current) != 1:
        st.error("Có nhiều hơn một luồng, hoặc không có luồng nào, đang được dùng. Quản trị viên cần kiểm tra.")
        return
    deployment = current.iloc[0]
    seconds = pd.to_numeric(windows.get("window_seconds"), errors="coerce").max() if not windows.empty else None
    span = "từng khoảng thời gian" if seconds is None or pd.isna(seconds) else (
        "từng giờ" if seconds == 3600 else f"từng {ui.number(seconds / 60)} phút"
    )
    received = ui.number(windows["review_count"].sum()) if not windows.empty else "Chưa có dữ liệu"
    low = ui.number(windows["negative_count"].sum()) if "negative_count" in windows else "Chưa có dữ liệu"
    with ui.card("steps"):
        st.subheader("Luồng này làm gì")
        ui.pipeline_stepper(
            [
                {"title": "Nhận đánh giá", "badge": received, "subtitle": "đánh giá đã nhận qua Kafka"},
                {
                    "title": f"Gom theo {span}",
                    "badge": ui.number(len(windows)),
                    "subtitle": "lượt tính; mỗi lượt Spark đếm đánh giá và tính điểm cho một sản phẩm",
                },
                {"title": "Tìm đánh giá thấp", "badge": low, "subtitle": "đánh giá thấp cần để ý"},
            ]
        )
        updated = local_time(deployment.get("heartbeat_at"))
        st.caption(
            (f"Lần nhận dữ liệu gần nhất: {updated} (giờ Việt Nam). " if updated else "Luồng chưa nhận dữ liệu nào. ")
            + "Trang tự cập nhật mỗi 10 giây; số liệu đứng yên nghĩa là chưa có đánh giá mới."
        )
    if windows.empty:
        ui.empty_state("Chưa có kết quả", "Kết quả sẽ hiện khi luồng nhận được đánh giá.", "hourglass_empty")
        return

    windows = windows.assign(
        start=pd.to_datetime(windows["window_start"], utc=True, errors="coerce"),
        product_name=windows["product_id"].map(names).fillna(windows["product_id"]),
    )
    windows["other_count"] = windows["review_count"] - windows["negative_count"]
    with ui.card("chart"):
        buckets, date_format, unit = ui.time_buckets(windows["start"])
        st.subheader(f"Đánh giá nhận được mỗi {unit}")
        per_day = (
            windows.assign(day=buckets)
            .groupby("day", as_index=False)[["other_count", "negative_count"]]
            .sum()
            .rename(columns={"other_count": "Các đánh giá khác", "negative_count": "Đánh giá thấp"})
        )
        figure = px.bar(
            per_day,
            x="day",
            y=["Các đánh giá khác", "Đánh giá thấp"],
            color_discrete_sequence=ui.COLORS[:2],
            labels={"day": "", "value": "", "variable": ""},
        )
        figure.update_layout(hovermode="x unified", bargap=0.2)
        figure.update_traces(hovertemplate="%{y}")
        ui.chart(figure, 320, date_format=date_format)
    with ui.card("peaks"):
        st.subheader("Lúc nào sản phẩm bị chê nhiều nhất")
        peaks = windows.loc[windows["negative_count"].gt(0)].nlargest(5, "negative_count")
        if peaks.empty:
            ui.empty_state("Chưa có đánh giá thấp", "Chưa sản phẩm nào bị chê trong dữ liệu đã nhận.", "thumb_up")
        else:
            st.markdown(
                "".join(
                    ui.bar_row_html(
                        icons.get(row["product_id"], "inventory_2"),
                        row["product_name"],
                        f"{ui.number(row['negative_count'])} đánh giá thấp · {local_time(row['start'])}",
                        row["negative_count"] / peaks["negative_count"].max(),
                    )
                    for _, row in peaks.iterrows()
                ),
                unsafe_allow_html=True,
            )
    with st.expander("Chi tiết kỹ thuật"):
        st.caption(
            f"Phiên: {deployment['generation']} · Watermark: {deployment.get('watermark') or 'chưa có'} · "
            f"Lô đã lưu: {deployment.get('last_batch')}"
        )
        watermark = pd.to_datetime(deployment.get("watermark"), utc=True, errors="coerce")
        ends = pd.to_datetime(windows["window_end"], utc=True, errors="coerce")
        windows["window_status"] = "Chưa xác định"
        if not pd.isna(watermark):
            windows["window_status"] = ends.le(watermark).map({True: "Đã chốt", False: "Còn nhận thêm"})
        ui.table(
            windows,
            ["product_name", "window_start", "window_end", "review_count", "avg_rating", "negative_count", "window_status"],
            detail=["product_id", "batch_id", "updated_at"],
        )
        ui.download(windows.drop(columns=["start", "other_count"]), "cua-so-streaming.csv")


render()
