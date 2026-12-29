"""Dashboard for the attributed Online Retail II (>1M rows) invoice-line mart with Monthly Seasonality & Daily Volume."""

from decimal import Decimal
import pandas as pd
import plotly.express as px
import streamlit as st
from psycopg2 import Error as PostgreSQLError

from dashboard import ui
from serving.retail import SOURCE_URL, read_daily

ui.setup_page("Giao dịch lịch sử", "Hóa đơn thật của một cửa hàng bán lẻ trực tuyến tại Anh.", "retail-history")
if st.session_state.get("dashboard_data_scope") not in {"real", "all"}:
    ui.empty_state("Không có giao dịch lịch sử trong phạm vi này", "Mở Nguồn dữ liệu ở thanh bên trái rồi chọn Dữ liệu thật hoặc Tất cả nguồn.")
    st.stop()
try:
    daily = read_daily()
except (ConnectionError, PostgreSQLError):
    ui.empty_state("Chưa kết nối được kho giao dịch", "Kiểm tra kết nối PostgreSQL và thử lại.")
    st.stop()
if daily.empty:
    ui.empty_state("Chưa có phiên dữ liệu giao dịch", "Bảng tổng hợp sẽ xuất hiện sau khi đối soát và xuất bản.")
    st.stop()

start, end = daily["invoice_day"].min(), daily["invoice_day"].max()
ui.source_line("real", "Dữ liệu thật", end)
with ui.card("1"):
    period = st.date_input("Khoảng ngày trên hóa đơn", (start, end), min_value=start, max_value=end, format="DD/MM/YYYY")
    if len(period) != 2:
        st.info("Chọn đủ ngày đầu và ngày cuối.")
        st.stop()

shown = daily.loc[daily["invoice_day"].between(*period)].copy()
amount = sum(shown["line_amount"], Decimal(0))
ui.metrics(
    [
        ("Dòng hóa đơn", ui.number(shown["transaction_lines"].sum())),
        ("Dòng bị hủy", ui.number(shown["cancellations"].sum())),
        ("Tổng giá trị", f"£{ui.number(amount)}", "Đã trừ hàng hủy, trả"),
    ]
)
if shown.empty:
    st.info("Không có hóa đơn trong khoảng ngày này.")
else:
    with ui.card("months"):
        st.subheader("Giá trị hóa đơn theo tháng")
        months = (
            shown.assign(
                month=pd.to_datetime(shown["invoice_day"]).dt.to_period("M").dt.to_timestamp(),
                amount=pd.to_numeric(shown["line_amount"], errors="coerce"),
            )
            .groupby("month", as_index=False)["amount"]
            .sum()
        )
        best = months["amount"].idxmax()
        figure = px.bar(months, x="month", y="amount", labels={"month": "", "amount": "Bảng Anh (£)"})
        figure.update_traces(
            marker_color=[ui.COLORS[1] if i == best else ui.COLORS[0] for i in months.index],
            hovertemplate="%{x|%m/%Y}: £%{y:,.0f}<extra></extra>",
        )
        figure.add_annotation(
            x=months.loc[best, "month"],
            y=months.loc[best, "amount"],
            text=f"Cao nhất: tháng {months.loc[best, 'month']:%m/%Y}",
            showarrow=False,
            yshift=14,
            font=dict(color="#e8edf5"),
        )
        ui.chart(figure, 330, date_format="%m/%Y")
    with ui.card("days"):
        buckets, date_format, unit = ui.time_buckets(shown["invoice_day"])
        st.subheader(f"Số dòng hóa đơn mỗi {unit}")
        figure = px.bar(
            shown.assign(bucket=buckets).groupby("bucket", as_index=False)["transaction_lines"].sum(),
            x="bucket",
            y="transaction_lines",
            color_discrete_sequence=[ui.COLORS[2]],
            labels={"bucket": "", "transaction_lines": "Dòng hóa đơn"},
        )
        ui.chart(figure, 280, date_format=date_format)
    with st.expander("Xem bảng số liệu"):
        ui.download(shown, "online-retail-ii-theo-ngay.csv")
        ui.table(shown, ["invoice_day", "transaction_lines", "cancellations", "line_amount", "currency"])

st.caption("Nguồn: [Online Retail II](" + SOURCE_URL + "), Daqing Chen, UCI Machine Learning Repository, 2012. CC BY 4.0.")
