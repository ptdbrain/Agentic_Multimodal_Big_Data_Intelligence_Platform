"""Answers a shopper's question by counting what buyers wrote. No sentence here is generated."""

from html import escape

import streamlit as st

from dashboard import advice, insights, ui

ui.setup_page("Hỏi người đã mua", "Đặt câu hỏi, xem bao nhiêu người khen, bao nhiêu người chê và họ viết gì.", "ask")
parts, history = insights.open_page("review_parts", "advice_history")
names = history.drop_duplicates("product_id").set_index("product_id")["product_name"]
parts = insights.source_filter(parts, "ask_source")
fakes = parts.loc[parts["in_ring"].eq(1), "review_id"].nunique()
parts = parts.loc[parts["in_ring"].eq(0)]
EXAMPLES = [
    "Pin có dùng được cả ngày không?",
    "Chơi game có nóng máy không?",
    "Camera chụp đêm thế nào?",
    "Giao hàng có nhanh không?",
]


def use_example():
    if st.session_state["ask_example"]:
        st.session_state["ask_question"] = st.session_state["ask_example"]
        st.session_state["ask_example"] = None


with ui.card("ask"):
    left, right = st.columns([1.4, 1])
    question = left.text_input("Bạn muốn hỏi gì?", placeholder=EXAMPLES[0], key="ask_question", max_chars=200)
    choices = sorted(names.loc[names.index.isin(parts["product_id"])].dropna().unique())
    if st.session_state.get("ask_product") not in [None, *choices]:
        st.session_state["ask_product"] = None
    product = right.selectbox(
        "Về sản phẩm (gõ để tìm)", choices, index=None, placeholder="Tất cả sản phẩm", key="ask_product"
    )
    st.pills("Câu hỏi gợi ý", EXAMPLES, key="ask_example", on_change=use_example)
if not question.strip():
    ui.empty_state("Hãy đặt một câu hỏi", "Hoặc bấm một câu gợi ý ở trên.", "forum")
    st.stop()

scope = parts.loc[parts["product_id"].map(names).eq(product)] if product else parts
aspects, found = insights.answer(scope, question)
topic = ", ".join(aspects) if aspects else "điều bạn hỏi"
sides = {liked: found.loc[found["liked"].eq(liked)].drop_duplicates("review_id") for liked in (1, 0)}
good, bad = len(sides[1]), len(sides[0])
if not good + bad:
    ui.empty_state(
        "Chưa ai nhắc tới điều này",
        "Thử hỏi về pin, camera, màn hình, âm thanh, giá, giao hàng hoặc người bán"
        + (", hay bỏ chọn sản phẩm." if product else "."),
        "search_off",
    )
    st.stop()

share = good / (good + bad)
tone = "buy" if share >= 0.7 else "caution" if share < 0.4 else "wait"
few = " Số người nhắc còn ít nên chỉ để tham khảo." if good + bad < 10 else ""
summary = "Phần lớn hài lòng" if share >= 0.7 else "Phần lớn chưa hài lòng" if share < 0.4 else "Ý kiến chia đôi"
st.markdown(
    f'<div class="advice {tone}"><div class="advice-head">{ui.icon_html("forum")}<div class="advice-main">'
    f'<div class="item-sub">{escape(product or "Tất cả sản phẩm")} · {escape(topic)}</div>'
    f'<div class="advice-verdict">{summary}</div></div></div>'
    f'<div class="advice-copy"><b>{ui.number(good)}</b> người khen, <b>{ui.number(bad)}</b> người chê.{few}</div>'
    f'<div class="split" role="img" aria-label="{ui.number(share * 100)}% khen"><i style="width:{share * 100:.1f}%"></i></div></div>',
    unsafe_allow_html=True,
)
if fakes:
    st.caption(f"Đã bỏ {ui.number(fakes)} đánh giá của các nhóm tài khoản đáng ngờ.")

for column, liked, heading, icon in zip(
    st.columns(2), (1, 0), ("Người khen nói", "Người chê nói"), ("thumb_up", "thumb_down")
):
    with column, ui.card(f"said-{liked}"):
        st.subheader(heading)
        quotes = sides[liked].drop_duplicates("sentence").head(5)
        if quotes.empty:
            ui.empty_state("Không có ai", "Chưa thấy ý kiến nào theo chiều này.", icon)
        for row in quotes.to_dict("records"):
            where = " · ".join(
                p
                for p in (
                    None if product else names.get(row["product_id"]),
                    insights.shop(row["product_id"]),
                    ui.day(row["day"]),
                    f"{row['rating']:g} ★",
                    insights.source_name(row["source_group"]),
                )
                if p
            )
            st.markdown(ui.item_row_html(icon, f"“{row['sentence']}”", where), unsafe_allow_html=True)

if not product:
    counted = found.loc[found["liked"].notna()].drop_duplicates(["review_id", "liked"])
    ranking = counted.groupby("product_id")["liked"].agg(["size", "sum"]).query("size >= 10")
    ranking["share"] = ranking["sum"].astype(float) / ranking["size"]
    ranking = ranking.sort_values(["share", "size"], ascending=False)
    if len(ranking) >= 5:
        with ui.card("ask-ranking"):
            st.subheader("Sản phẩm được khen nhiều nhất về điều này")
            st.caption("Chỉ tính sản phẩm có từ 10 lượt nhắc trở lên.")
            ranking["name"] = ranking.index.map(names)
            for key, row in ranking.drop_duplicates("name").head(5).iterrows():
                advice.linked(
                    ui.bar_row_html(
                        "thumb_up",
                        " · ".join(p for p in (row["name"], insights.shop(key)) if p),
                        f"{ui.number(row['share'] * 100)}% khen, {ui.number(row['size'])} lượt nhắc",
                        row["share"],
                    ),
                    key,
                    row["name"],
                    "ask",
                )
