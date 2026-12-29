"""Alerts in plain language; detector evidence stays one click away."""

import json
import pandas as pd
import plotly.express as px
import streamlit as st
from dashboard import ui
from dashboard.experience import options, search_frame, set_widgets

ANOMALY_COLORS = {
    "PRICE_ANOMALY": ui.COLORS[0],
    "PRICE_IQR_OUTLIER": ui.COLORS[4],
    "RATING_DROP": ui.COLORS[2],
    "REVIEW_BOMBING": ui.COLORS[1],
    "REVIEW_BURST": ui.COLORS[3],
    "ML_ISOLATION_FOREST": ui.COLORS[6],
}
ui.setup_page("Cảnh báo", "Những thay đổi lạ về giá và đánh giá mà hệ thống tự phát hiện.", "anomalies")
with ui.warehouse() as db:
    events = db.get_anomaly_events()
    products = db.read_table("products")
    causal = db.read_table("serving_alerts", order_by="updated_at", limit=200)
    causal_history = (
        db.read_table("serving_alert_history", order_by="observed_at", limit=1000)
        if not causal.empty
        else pd.DataFrame()
    )


def label(kind):
    return ui.ANOMALY_LABELS.get(kind, str(kind))


if events.empty:
    ui.empty_state(
        "Chưa có cảnh báo",
        "Hệ thống chưa phát hiện thay đổi lạ. Nếu dữ liệu còn ít thì có thể chưa đủ để nhận biết.",
        "notifications",
    )
else:
    names = products.set_index("product_id")["product_name"].to_dict() if "product_name" in products else {}
    events = events.assign(product_name=events["entity_id"].map(names).fillna(events["entity_id"].astype(str)))
    # Fixed order so a color always means the same kind of alert.
    order = [name for kind, name in ui.ANOMALY_LABELS.items() if events["anomaly_type"].eq(kind).any()]
    colors = {name: ANOMALY_COLORS.get(kind, "#a9b6ca") for kind, name in ui.ANOMALY_LABELS.items()}
    counts = events["anomaly_type"].map(label).value_counts()
    ui.metrics([("Tất cả", ui.number(len(events)), None, "rose"), *[(n, ui.number(counts[n])) for n in order]])

    with ui.card("days"):
        timed = events.assign(
            day=pd.to_datetime(events["timestamp"], utc=True, errors="coerce"),
            kind=events["anomaly_type"].map(label),
        ).dropna(subset=["day"])
        st.subheader("Khi nào có nhiều cảnh báo")
        if timed.empty:
            ui.empty_state("Chưa rõ ngày", "Các cảnh báo này không kèm thời điểm.", "event")
        else:
            timed["day"], date_format, _ = ui.time_buckets(timed["day"])
            figure = px.bar(
                timed.groupby(["day", "kind"], as_index=False).size(),
                x="day",
                y="size",
                color="kind",
                category_orders={"kind": order},
                color_discrete_map=colors,
                labels={"day": "", "size": "Số cảnh báo", "kind": ""},
            )
            figure.update_layout(hovermode="x unified", bargap=0.2)
            figure.update_traces(hovertemplate="%{y}")
            ui.chart(figure, 320, date_format=date_format)

    with ui.card("log"):
        a, b, c = st.columns([2, 1.4, 0.65], vertical_alignment="bottom")
        query = a.text_input("Tìm cảnh báo", placeholder="Ví dụ: Galaxy S24", key="events_query")
        selected = b.multiselect(
            "Loại cảnh báo", options(events, "anomaly_type"), format_func=label, placeholder="Tất cả", key="events_types"
        )
        c.button("Xóa bộ lọc", on_click=set_widgets, kwargs={"events_query": "", "events_types": []}, width="stretch")
        shown = search_frame(events, query, ["product_name", "entity_id", "event_id", "description", "anomaly_type"])
        if selected:
            shown = shown.loc[shown["anomaly_type"].isin(selected)]
        if shown.empty:
            ui.empty_state("Không tìm thấy cảnh báo", "Thử từ khác hoặc bấm Xóa bộ lọc.", "search_off")
        else:
            count, export = st.columns([5, 1], vertical_alignment="center")
            count.markdown(f"**{ui.number(len(shown))} cảnh báo**")
            with export:
                ui.download(shown, "bat-thuong.csv")
            ui.table(
                shown.assign(timestamp=pd.to_datetime(shown["timestamp"], utc=True, errors="coerce").dt.date),
                ["product_name", "anomaly_type", "timestamp"],
                height=380,
                detail=[
                    "event_id",
                    "entity_id",
                    "score",
                    "description",
                    "run_id",
                    "data_quality_status",
                    "baseline_sample_size",
                    "baseline_sample_unit",
                    "baseline_method",
                    "baseline_start",
                    "baseline_end",
                    "current_sample_size",
                ],
            )

with st.expander("Hệ thống phát hiện bằng cách nào"):
    st.markdown(
        "- **Giá thay đổi bất thường:** giá lệch xa so với những ngày khác của chính sản phẩm đó.\n"
        "- **Điểm đánh giá giảm mạnh:** điểm thấp hẳn so với 7 ngày trước.\n"
        "- **Đánh giá thấp dồn dập:** rất nhiều đánh giá thấp trong cùng một giờ.\n"
        "- **Nhiều dấu hiệu lạ cùng lúc:** mô hình học máy Isolation Forest xét giá, điểm và số đánh giá cùng nhau."
    )
with st.expander("Kiểm tra giá tức thời (dành cho quản trị)"):
    if causal.empty:
        st.info("Chưa có đánh giá thống kê được xác nhận cho nguồn đang chọn.")
    else:
        states = st.multiselect(
            "Tình trạng",
            ["firing", "clear", "insufficient_data"],
            default=["firing"],
            format_func=ui.VALUE_LABELS["state"].get,
            key="causal_states",
        )
        selected_causal = causal.loc[causal["state"].isin(states)]
        if selected_causal.empty:
            st.caption("Không có mục nào ở tình trạng này trong 200 lần kiểm tra gần nhất.")
        else:
            ui.table(
                selected_causal,
                ["product_id", "event_type", "state", "score", "window_end"],
                detail=["event_id", "revision", "window_start", "generation", "updated_at"],
            )
            ui.download(selected_causal, "canh-bao-thong-ke.csv")
            event_id = st.selectbox("Xem bằng chứng của", selected_causal["event_id"].tolist())
            evidence = selected_causal.loc[selected_causal["event_id"].eq(event_id)].iloc[0]
            st.json(json.loads(evidence["evidence_json"]), expanded=False)
            if not causal_history.empty:
                ui.table(causal_history.loc[causal_history["event_id"].eq(event_id)])
