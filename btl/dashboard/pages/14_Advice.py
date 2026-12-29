"""One product, one answer: buy, wait or be careful, with the evidence underneath."""

from html import escape

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from dashboard import advice, insights, ui
from dashboard.navigation import page_groups

ui.setup_page("Tư vấn mua hàng", "Chọn sản phẩm để biết nên mua, nên chờ hay nên cẩn thận, kèm lý do.", "advice")
with ui.warehouse() as db:
    products, reviews, results = advice.load(db)
    dataset = db.context.resolve("products").id if hasattr(db, "context") else None
if products.empty:
    ui.empty_state(
        "Chưa có sản phẩm", "Chọn bộ dữ liệu khác trong mục Nguồn dữ liệu ở thanh bên trái.", "shopping_cart"
    )
    st.stop()

known = products.drop_duplicates("product_id").set_index("product_id", drop=False)
known["product_name"] = known["product_name"].fillna(known["product_id"]).astype(str)


def select(product_id):
    """The address holds the choice, so a link or the Back button opens the same product."""
    st.query_params["id"] = product_id


def pick_name():
    select(advice.ranked(known.loc[known["product_name"].eq(st.session_state["advice_name"])], results)[0])


def pick_offer():
    if st.session_state["advice_offer"]:
        select(st.session_state["advice_offer"])


current = st.query_params.get("id")
if current not in known.index:
    current = advice.ranked(known, results)[0]
product, result = known.loc[current], results[current]
offers = known.loc[known["product_name"].eq(product["product_name"])]
platforms = {
    row["product_id"]: ui.platform_name(row["product_id"], row.get("subcategory"), row.get("source_name"))
    for row in offers.to_dict("records")
}
places = {}
for row in offers.to_dict("records"):
    shop, seller = platforms[row["product_id"]], row.get("seller")
    # Two sellers on one marketplace are told apart by the seller's name
    alone = shop and list(platforms.values()).count(shop) == 1
    places[row["product_id"]] = (
        shop.title() if alone else str(seller) if pd.notna(seller) else (shop or "Nơi bán").title()
    )

with ui.card("controls"):
    left, right = st.columns([2, 1])
    st.session_state["advice_name"] = product["product_name"]
    left.selectbox(
        "Sản phẩm (gõ để tìm)", sorted(known["product_name"].unique()), key="advice_name", on_change=pick_name
    )
    if len(offers) > 1:
        st.session_state["advice_offer"] = current
        right.segmented_control(
            "Nơi bán", list(places), format_func=places.get, key="advice_offer", on_change=pick_offer
        )

price, currency = result["price"], product.get("currency")
reasons = list(result["reasons"])
cheaper = [
    key
    for key in offers.index
    if key != current
    and results[key]["verdict"] != "caution"
    and known.loc[key].get("currency") == currency
    and price["current"]
    and results[key]["price"]["current"]
    and results[key]["price"]["current"] < 0.98 * price["current"]
]
if cheaper:
    best = min(cheaper, key=lambda key: results[key]["price"]["current"])
    saving = price["current"] - results[best]["price"]["current"]
    reasons.append(("info", f"{places[best]} đang rẻ hơn {ui.number(saving)} {currency}."))

ring = insights.ring_notice(dataset, current)
if ring is not None:
    clean = (
        "" if pd.isna(ring["stars_without"]) else f" Bỏ chúng ra, điểm là {ui.number(ring['stars_without'], 1)} sao."
    )
    reasons.append(
        ("bad", f"{ui.number(ring['ring_reviews'])} đánh giá đến từ một nhóm tài khoản viết giống nhau.{clean}")
    )

label, icon, meaning = advice.VERDICTS[result["verdict"]]
facts = " · ".join(str(product[n]) for n in ("brand", "category") if pd.notna(product.get(n)))
icons = {"good": "check_circle", "bad": "error", "info": "info"}
amount = f"{ui.number(price['current'])} {currency}" if price["current"] else "Chưa rõ giá"
low = f"Thấp nhất {price['days']} ngày qua: {ui.number(price['low'])} {currency}" if price["days"] > 1 else ""
st.markdown(
    f'<div class="advice {result["verdict"]}"><div class="advice-head">{ui.icon_html(icon)}<div class="advice-main">'
    f'<div class="item-sub">{escape(facts)} · {escape(places[current])}</div>'
    f'<div class="advice-name">{escape(product["product_name"])}</div></div>'
    f'<div class="advice-price">{escape(amount)}'
    f"<small>{escape(low)}</small></div></div>"
    f'<div class="advice-verdict">{label}</div><div class="advice-copy">{meaning}</div>'
    '<ul class="reasons">'
    + "".join(
        f'<li class="{tone}">{ui.icon_html(icons[tone])}<span>{escape(text)}</span></li>' for tone, text in reasons
    )
    + "</ul></div>",
    unsafe_allow_html=True,
)
if ring is not None:
    network = next(page for _, pages in page_groups() for key, page in pages if key == "review-network")
    st.page_link(
        network, label="Xem nhóm tài khoản này", icon=":material/hub:", query_params={"ring": f"{ring['ring_id']:.0f}"}
    )
link = str(product.get("source_url") or "")
if product.get("source_group") == "simulation":
    st.caption("Đây là ví dụ minh họa: sản phẩm, giá và đánh giá do hệ thống tạo ra, không dùng để mua hàng thật.")
elif link.startswith(("https://", "http://")):
    seen = f"Giá ghi nhận ngày {ui.day(price['history'].index[-1])}. " if price["current"] else ""
    st.caption(f"{seen}Hãy xem lại giá trên trang bán trước khi đặt hàng.")
    st.link_button(f"Mở trên {places[current]}", link, icon=":material/open_in_new:")

chart, compare = st.columns([1.7, 1])
with chart, ui.card("history"):
    st.subheader("Lịch sử giá")
    if price["days"] < 2:
        ui.empty_state("Chưa đủ lịch sử giá", "Cần ít nhất hai ngày có giá để vẽ biểu đồ.", "show_chart")
    else:
        history = price["history"]
        figure = go.Figure(
            go.Scatter(
                x=history.index,
                y=history,
                mode="lines",
                line=dict(width=3, color=ui.COLORS[0]),
                name="Giá",
                hovertemplate="%{y:,.0f}",
            )
        )
        figure.add_hline(
            y=price["usual"],
            line=dict(dash="dot", color="#a9b6ca"),
        )
        figure.add_scatter(
            x=[history.index[-1]],
            y=[price["current"]],
            mode="markers",
            marker=dict(size=11, color=ui.COLORS[1]),
            name="Hiện tại",
            hovertemplate="%{y:,.0f}",
        )
        figure.update_layout(showlegend=False, hovermode="x unified")
        ui.chart(figure, 300, date_format="%d/%m")
        st.caption("Đường chấm là giá thường ngày, chấm cam là giá hiện tại.")
with compare, ui.card("offers"):
    st.subheader("So sánh nơi bán")
    if len(offers) == 1:
        ui.empty_state("Chỉ thấy một nơi bán", "Bộ dữ liệu này chưa có sản phẩm cùng tên ở nơi khác.", "storefront")
    else:
        lines = []
        for key in sorted(offers.index, key=lambda k: results[k]["price"]["current"] or float("inf")):
            other = results[key]
            stars, amount = other["reviews"]["average"], other["price"]["current"]
            lines.append(
                f'<tr{" class=here" if key == current else ""}><th scope="row">{escape(places[key])}</th>'
                f"<td>{ui.number(amount) if amount else '–'}</td><td>{ui.number(stars, 1) + ' ★' if stars else '–'}</td>"
                f"<td>{advice.badge(other['verdict'])}</td></tr>"
            )
        st.markdown(
            '<table class="platform-table"><thead><tr><th>Nơi bán</th>'
            f"<th>Giá ({escape(str(currency))})</th><th>Điểm</th><th>Lời khuyên</th></tr></thead><tbody>{''.join(lines)}</tbody></table>",
            unsafe_allow_html=True,
        )

own = reviews.loc[reviews["product_id"].eq(current)]
for column, heading, mentions, blank in zip(
    st.columns(2),
    ("Người mua khen", "Người mua chê"),
    advice.opinions(own),
    ("Chưa thấy lời khen cụ thể", "Chưa thấy lời chê cụ thể"),
):
    with column, ui.card("liked" if "khen" in heading else "disliked"):
        st.subheader(heading)
        if not mentions:
            ui.empty_state(blank, "Chưa có đánh giá nào nhắc tới điểm cụ thể.", "reviews")
        largest = max((m["count"] for m in mentions), default=1)
        st.markdown(
            "".join(
                ui.bar_row_html(
                    "thumb_up" if "khen" in heading else "thumb_down",
                    m["aspect"],
                    f"{m['count']} lượt nhắc",
                    m["count"] / largest,
                    m["quote"],
                )
                for m in mentions[:5]
            ),
            unsafe_allow_html=True,
        )

amounts = pd.Series({key: value["price"]["current"] for key, value in results.items()}, dtype=float).reindex(
    known.index
)
similar = known.loc[
    known["category"].eq(product.get("category"))
    & known["product_name"].ne(product["product_name"])
    & known["currency"].eq(currency)
    & known.index.map(lambda key: results[key]["verdict"] in ("buy", "ok"))
    & (amounts.between(0.6 * price["current"], 1.3 * price["current"]) if price["current"] else False)
]
if not similar.empty:
    st.subheader("Lựa chọn tương tự đáng xem")
    order = advice.ranked(similar, results)
    advice.cards(similar.loc[order].drop_duplicates("product_name").head(4), results, "similar")
