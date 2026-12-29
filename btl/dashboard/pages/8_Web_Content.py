from urllib.parse import urlsplit
import plotly.express as px
import streamlit as st
from analytics.basic import article_source_breakdown
from dashboard import ui
from dashboard.experience import options, search_frame, set_widgets

ui.setup_page("Bài viết", "Tìm và đọc bài viết, thảo luận về công nghệ.", "articles")
with ui.warehouse(kind="web") as db:
    articles = db.read_table("articles", order_by="collected_at", limit=1000)
    daily = db.read_table("article_daily_stats", order_by="date")
if articles.empty:
    ui.empty_state(
        "Chưa có bài viết",
        "Mở Nguồn dữ liệu ở thanh bên trái rồi chọn một loại dữ liệu khác.",
    )
    st.stop()
with ui.card("1"):
    a, b, c = st.columns([2, 1, 0.65], vertical_alignment="bottom")
    query = a.text_input("Tìm bài viết", placeholder="Ví dụ: máy ảnh, điện thoại", key="articles_query")
    sources = b.multiselect("Nguồn bài viết", options(articles, "source_name"), placeholder="Tất cả", key="articles_sources")
    c.button("Xóa bộ lọc", on_click=set_widgets, kwargs={"articles_query": "", "articles_sources": []}, width="stretch")
shown = search_frame(articles, query, ["title", "body", "source_name"])
if sources:
    shown = shown.loc[shown["source_name"].isin(sources)]
library, reader = st.columns([1.15, 1]) if not shown.empty else (st.container(), None)
with library, ui.card("library"):
    title, export = st.columns([3, 1], vertical_alignment="center")
    title.subheader(f"{ui.number(len(shown))} bài viết")
    if shown.empty:
        ui.empty_state("Không tìm thấy bài viết", "Thử từ khác hoặc bấm Xóa bộ lọc.", "search_off")
    else:
        with export:
            ui.download(shown, "bai-viet.csv")
        ui.table(shown, ["published_at", "source_name", "title"], height=640, detail=["source_url", "collected_at"])
if not shown.empty:
    with reader, ui.card("reader"):
        titles = shown.set_index("article_id")["title"].astype(str).to_dict()
        selected = st.selectbox("Đọc bài viết", list(titles), format_func=titles.get, key="article_detail")
        record = shown.loc[shown["article_id"].eq(selected)].iloc[0]
        st.subheader(str(record["title"]))
        st.caption(f"{record['source_name']} · Thu thập ngày {ui.day(record.get('collected_at')) or 'chưa rõ'}")
        with st.container(height=470, border=False, key="article-text"):
            st.text(str(record["body"]))
        link = str(record.get("source_url") or "")
        if urlsplit(link).scheme in ("http", "https"):
            st.link_button("Mở trang gốc", link, icon=":material/open_in_new:")
with st.expander("Thống kê bài viết"):
    by_source = article_source_breakdown(shown)
    if not by_source.empty:
        st.markdown("**Theo nguồn**")
        ui.table(by_source)
        ui.download(by_source, "co-cau-nguon-bai-viet.csv")
    st.markdown("**Theo thời gian xuất bản**")
    st.caption("Tính trên toàn bộ bài có ngày xuất bản, không áp dụng ô tìm kiếm ở trên. Giờ UTC.")
    counts = daily.loc[daily["source_name"].isin(sources)] if sources and not daily.empty else daily
    if not counts.empty:
        buckets, date_format, _ = ui.time_buckets(counts["date"])
        counts = counts.assign(date=buckets).groupby(["date", "source_name"], as_index=False)["article_count"].sum()
        ui.chart(
            px.bar(
                counts,
                x="date",
                y="article_count",
                color="source_name",
                labels={"date": "Ngày", "article_count": "Số bài", "source_name": "Nguồn"},
                color_discrete_sequence=ui.COLORS,
            ),
            date_format=date_format,
        )
    else:
        st.info("Chưa có bài viết nào kèm ngày xuất bản.")
