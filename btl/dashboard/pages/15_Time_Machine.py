"""Goes back to any past day, shows the price advice of that day and what the price did in the week after."""

from html import escape

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from dashboard import advice, insights, ui

ui.setup_page(
    "Cỗ máy thời gian",
    "Quay về một ngày đã qua, xem hệ thống khuyên gì và lời khuyên đó có đúng không.",
    "time-machine",
)
(history,) = insights.open_page("advice_history")
MARKS = {1.0: ("Khuyên đúng", "check_circle", "good"), 0.0: ("Khuyên sai", "cancel", "bad")}
shown = insights.source_filter(history, "time_source")
if shown.empty:
    ui.empty_state("Nguồn này chưa có dữ liệu", "Chọn nguồn khác ở phía trên.", "history")
    st.stop()


def percent(value):
    return "Chưa có" if value is None or pd.isna(value) else f"{ui.number(value * 100)}%"


score = insights.scores(shown)
buy, wait = score.loc["buy"], score.loc["wait"]
ui.metrics(
    [
        ("Ngày đã xem lại", ui.number(len(shown)), f"{ui.number(shown['product_id'].nunique())} sản phẩm"),
        (
            "Khuyên “Nên mua” đúng",
            percent(buy["right"]),
            f"{ui.number(buy['count'])} lần. Đoán bừa: {percent(buy['chance'])}",
        ),
        (
            "Khuyên “Nên chờ” đúng",
            percent(wait["right"]),
            f"{ui.number(wait['count'])} lần. Đoán bừa: {percent(wait['chance'])}",
        ),
        (
            "Giá sau 7 ngày nếu chờ",
            "Chưa có"
            if pd.isna(wait["change"])
            else f"{'▼' if wait['change'] < 0 else '▲'} {ui.number(abs(wait['change']) * 100, 1)}%",
            "Trung bình của mọi lần khuyên “Nên chờ”",
        ),
    ]
)

real = insights.scores(history.loc[history["source_group"].eq("marketplace")])
if real["count"].sum():
    # The simulated days outnumber the real ones a thousand to one, so the real result is always said on its own
    said = [
        f"“{advice.VERDICTS[verdict][0]}” đúng {ui.number(line['right'] * line['count'])}/{ui.number(line['count'])} lần"
        for verdict, line in real.iterrows()
        if line["count"]
    ]
    st.caption(f"Riêng dữ liệu thật: {', '.join(said)}. Còn quá ít để kết luận.")

products = shown.drop_duplicates("product_id").set_index("product_id")
labels = {
    key: " · ".join(
        part for part in (row["product_name"], insights.shop(key), insights.source_name(row["source_group"])) if part
    )
    for key, row in products.iterrows()
}
judged = shown.loc[shown["correct"].notna()]


def go_to(product_id, day):
    st.query_params["id"], st.query_params["day"] = product_id, day


current = st.query_params.get("id")
if current not in labels:
    # Opens on a day that has an answer, with the biggest drop after "wait"
    first = judged.loc[judged["verdict"].eq("wait") & judged["correct"].astype(float).eq(1)]
    first = first if len(first) else shown
    best = first.loc[(first["later_price"].astype(float) / first["price"].astype(float)).fillna(9).idxmin()]
    current = best["product_id"]
    if "day" not in st.query_params:
        go_to(current, best["day"])
own = shown.loc[shown["product_id"].eq(current)].sort_values("day").set_index("day")
day = st.query_params.get("day")
if day not in own.index:
    day = own.index[len(own) // 2]

with ui.card("time"):
    left, right = st.columns([1.3, 1])
    st.session_state["time_product"], st.session_state["time_day"] = current, day
    left.selectbox(
        "Sản phẩm (gõ để tìm)",
        sorted(labels, key=labels.get),
        format_func=labels.get,
        key="time_product",
        on_change=lambda: go_to(st.session_state["time_product"], day),
    )
    right.select_slider(
        "Quay về ngày",
        list(own.index),
        format_func=ui.day,
        key="time_day",
        on_change=lambda: go_to(current, st.session_state["time_day"]),
    )

row = own.loc[day]
money = lambda value: f"{ui.number(value)} {row['currency']}"  # noqa: E731
label, icon, _ = advice.VERDICTS[row["verdict"]]
if pd.isna(row["later_price"]):
    outcome, tone = "Chưa đủ 7 ngày sau đó để biết kết quả.", "info"
    mark = ("Chưa có kết quả", "hourglass_empty")
else:
    change = row["later_price"] / row["price"] - 1
    moved = (
        "gần như không đổi"
        if abs(change) < 0.02
        else f"{'giảm' if change < 0 else 'tăng'} {ui.number(abs(change) * 100)}%"
    )
    outcome = f"Ngày {ui.day(row['later_day'])}, giá là {money(row['later_price'])}, {moved}."
    if pd.isna(row["correct"]):
        mark, tone = ("Không chấm", "remove"), "info"
        outcome += " Hôm đó hệ thống không khuyên mua hay chờ vì giá nên không tính đúng sai."
    else:
        mark, tone = MARKS[float(row["correct"])][:2], MARKS[float(row["correct"])][2]
        gap = money(abs(row["later_price"] - row["price"]))
        if row["verdict"] == "wait":
            outcome += f" Nếu chờ, bạn {'bớt được' if change < 0 else 'phải trả thêm'} {gap}."
        elif tone == "bad":
            outcome += f" Nếu mua ngay, bạn trả đắt hơn {gap}."
said, after = st.columns(2)
with said:
    st.markdown(
        f'<div class="advice {row["verdict"]}"><div class="advice-head">{ui.icon_html(icon)}<div class="advice-main">'
        f'<div class="item-sub">Ngày {ui.day(day)}, hệ thống nói về giá</div><div class="advice-verdict">{label}</div></div>'
        f'<div class="advice-price">{escape(money(row["price"]))}</div></div>'
        f'<ul class="reasons"><li class="info">{ui.icon_html("info")}<span>{escape(row["reason"])}</span></li></ul></div>',
        unsafe_allow_html=True,
    )
with after:
    st.markdown(
        f'<div class="advice outcome-{tone}"><div class="advice-head">{ui.icon_html(mark[1])}<div class="advice-main">'
        f'<div class="item-sub">Chuyện xảy ra sau đó</div><div class="advice-verdict">{mark[0]}</div></div></div>'
        f'<div class="advice-copy">{escape(outcome)}</div></div>',
        unsafe_allow_html=True,
    )

with ui.card("time-chart"):
    st.subheader("Hệ thống lúc đó chỉ biết phần nét liền")
    dates, amounts = pd.to_datetime(own.index), own["price"].astype(float)
    today = pd.Timestamp(day)
    figure = go.Figure()
    for name, part, style in (
        ("Đã biết", dates <= today, dict(width=3, color=ui.COLORS[0])),
        ("Chưa biết lúc đó", dates >= today, dict(width=2, color="#a9b6ca", dash="dot")),
    ):
        figure.add_scatter(
            x=dates[part], y=amounts[part], mode="lines", line=style, name=name, hovertemplate="%{y:,.0f}"
        )
    figure.add_scatter(
        x=[today], y=[row["price"]], mode="markers", marker=dict(size=13, color=ui.COLORS[1]), name="Ngày bạn chọn",
        hovertemplate="%{y:,.0f}",
    )  # fmt: skip
    if pd.notna(row["later_price"]):
        color = {"good": "#00a888", "bad": "#e5484d"}.get(tone, "#a9b6ca")
        figure.add_scatter(
            x=[pd.Timestamp(row["later_day"])], y=[row["later_price"]], mode="markers", name="7 ngày sau",
            marker=dict(size=13, color=color, symbol="diamond"), hovertemplate="%{y:,.0f}",
        )  # fmt: skip
    ui.chart(figure, 320, date_format="%d/%m")

st.subheader("Những lần đáng nhớ")
right_side, wrong_side = st.columns(2)
gain = judged.assign(change=judged["later_price"].astype(float) / judged["price"].astype(float) - 1)
gain = gain.loc[gain["verdict"].eq("wait") | gain["correct"].astype(float).eq(0)]
for column, value, heading in ((right_side, 1, "Khuyên đúng"), (wrong_side, 0, "Khuyên sai")):
    with column, ui.card(f"memorable-{value}"):
        st.markdown(f"**{heading}**")
        rows = gain.loc[gain["correct"].astype(float).eq(value)]
        rows = (
            rows.reindex(rows["change"].abs().sort_values(ascending=False).index)
            .drop_duplicates("product_name")
            .head(4)
        )
        if rows.empty:
            ui.empty_state("Chưa có lần nào", "Nguồn này chưa đủ ngày để chấm.", "history")
        for item in rows.to_dict("records"):
            key, when = item["product_id"], item["day"]
            shift = f"{'▼' if item['change'] < 0 else '▲'} {ui.number(abs(item['change']) * 100)}% sau 7 ngày"
            where = " · ".join(
                p for p in (ui.day(when), insights.shop(key), insights.source_name(item["source_group"])) if p
            )
            advice.linked(
                ui.item_row_html(ui.category_icon(item["category"]), item["product_name"], where)
                + f'<div class="row-foot">{advice.badge(item["verdict"])}<b>{shift}</b></div>',
                key, item["product_name"], f"memory-{value}", page="time-machine", day=when,
            )  # fmt: skip

with st.expander("Cách chấm điểm"):
    st.markdown(
        "- Mỗi ngày đã qua, hệ thống tính lại lời khuyên về giá chỉ từ những giá đã có đến hết ngày đó.\n"
        "- **Nên mua** đúng khi 7 ngày sau giá không rẻ hơn quá 2%. **Nên chờ** đúng khi 7 ngày sau giá rẻ hơn trên 2%.\n"
        "- **Đoán bừa** là tỷ lệ đúng nếu ngày nào cũng nói câu đó. Lời khuyên chỉ có ích khi cao hơn con số này.\n"
        "- Giá mô phỏng do chương trình tạo ra, nên tỷ lệ của phần mô phỏng chỉ cho thấy cách làm chạy đúng."
    )
    table = []
    for group, rows in history.groupby("source_group"):
        for verdict, line in insights.scores(rows).iterrows():
            table.append(
                {
                    "Nguồn": insights.source_name(group),
                    "Lời khuyên": advice.VERDICTS[verdict][0],
                    "Số lần chấm": int(line["count"]),
                    "Đúng": percent(line["right"]),
                    "Đoán bừa": percent(line["chance"]),
                }
            )
    st.dataframe(pd.DataFrame(table), hide_index=True, width="stretch")
