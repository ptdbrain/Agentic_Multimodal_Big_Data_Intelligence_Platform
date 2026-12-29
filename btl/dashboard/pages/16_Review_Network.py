"""Groups of accounts that review the same products together with nearly the same words."""

import re
from collections import Counter
from html import escape
from math import ceil, cos, pi, sin

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from dashboard import advice, insights, ui

ui.setup_page(
    "Mạng đánh giá ảo", "Tìm những nhóm tài khoản cùng khen hoặc cùng chê một loạt sản phẩm.", "review-network"
)
links, reviews, products, known = insights.open_page("ring_links", "ring_reviews", "ring_products", "insight_runs")
if reviews.empty:
    ui.empty_state("Không thấy nhóm nào", "Chưa có tài khoản nào cùng viết gần giống nhau trên nhiều sản phẩm.", "hub")
    st.stop()

rings = sorted(reviews["ring_id"].unique())
tones = reviews.groupby("ring_id")["rating"].mean()
ui.metrics(
    [
        (
            "Nhóm tài khoản",
            ui.number(len(rings)),
            f"{ui.number(reviews['user_id'].nunique())} tài khoản có liên kết với nhau",
        ),
        ("Đánh giá đáng ngờ", ui.number(len(reviews)), f"Trong {ui.number(known['reviews'].sum())} đánh giá đã quét"),
        ("Sản phẩm bị tác động", ui.number(products["product_id"].nunique()), "Có đánh giá của ít nhất một nhóm"),
    ]
)


wanted = pd.to_numeric(st.query_params.get("ring"), errors="coerce")
if st.session_state.get("ring_pick") not in rings:
    st.session_state["ring_pick"] = wanted if wanted in rings else rings[0]

with ui.card("network"):
    st.subheader("Bản đồ các nhóm")
    choice = st.segmented_control(
        "Chọn nhóm", rings, format_func=lambda ring: f"Nhóm {ring:.0f}", key="ring_pick", label_visibility="collapsed"
    )
    ring = choice or rings[0]
    figure, columns = go.Figure(), min(len(rings), 3)
    for index, name in enumerate(rings):
        members = sorted(reviews.loc[reviews["ring_id"].eq(name), "user_id"].unique())
        x0, y0 = 3 * (index % columns), -3 * (index // columns)
        spot = {
            user: (x0 + cos(2 * pi * i / len(members)), y0 + sin(2 * pi * i / len(members)))
            for i, user in enumerate(members)
        }
        color = ui.COLORS[1] if tones[name] < 3 else ui.COLORS[0]
        faded = 1 if name == ring else 0.35
        xs, ys = [], []
        for a, b in links.loc[links["ring_id"].eq(name), ["a", "b"]].itertuples(index=False):
            if a in spot and b in spot:
                xs += [spot[a][0], spot[b][0], None]
                ys += [spot[a][1], spot[b][1], None]
        figure.add_scatter(
            x=xs, y=ys, mode="lines", line=dict(width=1, color=color), opacity=faded * 0.6, hoverinfo="skip"
        )
        written = reviews.loc[reviews["ring_id"].eq(name)].groupby("user_id").size()
        figure.add_scatter(
            x=[spot[u][0] for u in members], y=[spot[u][1] for u in members], mode="markers", opacity=faded,
            marker=dict(size=[6 + written[u] for u in members], color=color, line=dict(width=1.5, color="#0b1220")),
            text=[f"Tài khoản …{u[-4:]}: {written[u]} đánh giá" for u in members], hovertemplate="%{text}<extra></extra>",
        )  # fmt: skip
        figure.add_annotation(
            x=x0, y=y0 - 1.4, text=f"Nhóm {name:.0f}", showarrow=False,
            font=dict(color="#e8edf5" if name == ring else "#a9b6ca"),
        )  # fmt: skip
    figure.update_layout(showlegend=False, xaxis_visible=False, yaxis=dict(visible=False, scaleanchor="x"))
    ui.chart(figure, 40 + 210 * ceil(len(rings) / columns))
    st.caption(
        "Mỗi chấm là một tài khoản, xanh là cùng khen, cam là cùng chê. Đường nối: hai tài khoản viết gần giống nhau trên ít nhất 3 sản phẩm chung."
    )

own = reviews.loc[reviews["ring_id"].eq(ring)]
hit = products.loc[products["ring_id"].eq(ring)].sort_values("ring_reviews", ascending=False)
near = links.loc[links["ring_id"].eq(ring), "similarity"].astype(float).mean()
times = pd.to_datetime(own["review_date"], utc=True, errors="coerce", format="mixed")
spread = int((times.groupby(own["product_id"]).max() - times.groupby(own["product_id"]).min()).dt.days.max())
together = "trong cùng một ngày" if spread == 0 else f"trong vòng {spread + 1} ngày"
bad = tones[ring] < 3
st.markdown(
    f'<div class="advice caution"><div class="advice-head">{ui.icon_html("hub")}<div class="advice-main">'
    f'<div class="item-sub">{insights.source_name(own["source_group"].iloc[0])} · Nhóm {ring:.0f}</div>'
    f'<div class="advice-name">{own["user_id"].nunique()} tài khoản cùng {"chê" if bad else "khen"} '
    f'{own["product_id"].nunique()} sản phẩm</div></div></div><ul class="reasons">'
    + "".join(
        f'<li class="bad">{ui.icon_html("error")}<span>{text}</span></li>'
        for text in (
            f"Câu chữ giống nhau {ui.number(near * 100)}% giữa các tài khoản.",
            f"Trên mỗi sản phẩm, cả nhóm đăng xong {together}.",
            f"{ui.number(len(own))} đánh giá, trung bình {ui.number(tones[ring], 1)} sao.",
        )
    )
    + "</ul></div>",
    unsafe_allow_html=True,
)

words, effect = st.columns([1.25, 1])
with words, ui.card("ring-words"):
    st.subheader("Họ viết gần như một câu")
    sample = own.loc[own["product_id"].eq(hit["product_id"].iloc[0])].drop_duplicates("review_text").head(5)
    st.caption(f"Cùng về {hit['product_name'].iloc[0]}. Chữ sáng là phần từ ba tài khoản trở lên viết trùng.")
    shared = Counter(word for text in sample["review_text"] for word in set(re.findall(r"\w+", text.lower())))
    for row in sample.itertuples():
        marked = "".join(
            f"<b>{escape(piece)}</b>" if shared[piece.lower()] >= 3 else escape(piece)
            for piece in re.split(r"(\w+)", row.review_text)
        )
        when = pd.to_datetime(row.review_date, utc=True)
        st.markdown(
            f'<div class="ring-quote"><div class="item-sub">Tài khoản …{escape(row.user_id[-4:])} · '
            f"{when:%d/%m/%Y} · {row.rating:g} ★</div>{marked}</div>",
            unsafe_allow_html=True,
        )
with effect, ui.card("ring-effect"):
    st.subheader("Điểm sao thay đổi ra sao")
    st.caption("So điểm đang hiện với điểm khi bỏ các đánh giá của nhóm.")
    for row in hit.head(6).to_dict("records"):
        clean = f"{ui.number(row['stars_without'], 2)} ★" if pd.notna(row["stars_without"]) else "Không còn đánh giá"
        advice.linked(
            ui.item_row_html(
                "shopping_bag",
                row["product_name"],
                " · ".join(p for p in (insights.shop(row["product_id"]), f"{row['ring_reviews']}/{row['reviews']} đánh giá là của nhóm") if p),
            )
            + f'<div class="row-foot"><span>{ui.number(row["stars"], 2)} ★ → </span><b>{clean}</b></div>',
            row["product_id"], row["product_name"], "ring",
        )  # fmt: skip

with st.expander("Cách tìm ra các nhóm"):
    st.markdown(
        "- Spark so câu chữ của mọi đánh giá bằng MinHash LSH, cách tìm văn bản gần giống mà không phải so từng cặp.\n"
        "- Hai tài khoản được nối khi viết gần giống nhau trên cùng sản phẩm, cách nhau không quá 2 ngày, ở ít nhất 3 sản phẩm.\n"
        "- Câu dưới 8 từ như “Rất tốt” không được dùng, vì nhiều người thật cũng viết như vậy.\n"
        "- Đây là dấu hiệu để kiểm tra thêm, không phải kết luận ai đó gian lận."
    )
    for run in known.to_dict("records"):
        name = "Dữ liệu thật" if run["source_group"] == "marketplace" else "Mô phỏng"
        count = reviews.loc[reviews["dataset_id"].eq(run["dataset_id"]), "ring_id"].nunique()
        st.markdown(f"- {name}: {ui.number(run['reviews'])} đánh giá, tìm thấy {count} nhóm.")
    st.caption("Các nhóm trong dữ liệu mô phỏng được cài sẵn để thử xem hệ thống có tìm ra không.")
