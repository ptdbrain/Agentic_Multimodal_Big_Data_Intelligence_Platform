"""Home page: headline numbers with trends, platform comparison, price movers, alerts and the latest reviews."""

from html import escape
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from dashboard import advice, ui

WINDOWS = {"7 ngày": 7, "14 ngày": 14, "30 ngày": 30, "Toàn bộ": None}


def _platform(row_id, subcategory, source) -> str:
    return ui.platform_name(row_id, subcategory, source) or "KHÁC"


def _recent(frame, window):
    """Keep the last N days before the newest observation, not before today."""
    days = WINDOWS[window]
    dates = pd.to_datetime(frame["date"], utc=True, errors="coerce")
    return frame if days is None else frame.loc[dates > dates.max() - pd.Timedelta(days=days)]


def _trend(frame, dates, values, how="sum"):
    """Series per day (or month for long histories), oldest first."""
    if frame.empty:
        return pd.Series(dtype=float)
    buckets, _, _ = ui.time_buckets(frame[dates])
    return pd.to_numeric(frame[values], errors="coerce").groupby(buckets).agg(how).sort_index()


def weekly_change(frame, dates, values):
    """Text comparing the last 7 days with the 7 before, or None when either side is too thin to compare."""
    if frame.empty:
        return None
    when = pd.to_datetime(frame[dates], utc=True, errors="coerce").dt.floor("D")
    age = (when.max() - when).dt.days
    amounts = pd.to_numeric(frame[values], errors="coerce")
    now, before = amounts[age < 7].sum(), amounts[(age >= 7) & (age < 14)].sum()
    # shortcut: below 20 events a percentage is mostly noise, so nothing is shown
    if min(now, before) < 20 or age.max() < 13:
        return None
    change = (now / before - 1) * 100
    arrow = "▲" if change > 0 else "▼" if change < 0 else "•"
    return f"{arrow} {ui.number(abs(change), 1)}%"


def price_moves(prices, days=14):
    """First and last daily price per product and currency inside the newest `days` days."""
    if prices.empty or not {"date", "product_id", "avg_price", "currency"}.issubset(prices):
        return pd.DataFrame(columns=["product_id", "currency", "first", "last", "history", "change"])
    frame = prices.assign(
        date=pd.to_datetime(prices["date"], utc=True, errors="coerce"),
        avg_price=pd.to_numeric(prices["avg_price"], errors="coerce"),
    ).dropna(subset=["date", "avg_price", "currency"])
    frame = frame.loc[frame["avg_price"].gt(0) & (frame["date"] > frame["date"].max() - pd.Timedelta(days=days))]
    moves = (
        frame.sort_values("date")
        .groupby(["product_id", "currency"], as_index=False)
        .agg(first=("avg_price", "first"), last=("avg_price", "last"), history=("avg_price", list))
    )
    return moves.assign(change=(moves["last"] / moves["first"] - 1) * 100)


def _price_movers(moves, products):
    names = products.set_index("product_id") if "product_id" in products else pd.DataFrame()
    choice = st.segmented_control(
        "Chiều giá", ["Giảm giá", "Tăng giá"], default="Giảm giá", key="home_price_side", label_visibility="collapsed"
    )
    down = choice != "Tăng giá"
    shown = moves.loc[moves["change"].lt(0) if down else moves["change"].gt(0)]
    shown = shown.sort_values("change", ascending=down).head(5)
    if shown.empty:
        ui.empty_state("Không có sản phẩm nào", "Chưa thấy giá đổi theo chiều này trong 14 ngày gần nhất.", "payments")
        return
    rows = []
    for row in shown.itertuples():
        product = names.loc[row.product_id] if row.product_id in names.index else {}
        platform = _platform(row.product_id, product.get("subcategory"), product.get("source_name"))
        arrow, color = ("▼", "#00a888") if down else ("▲", "#e76624")
        rows.append(
            f'<div class="item-row"><span class="item-icon">{ui.icon_html(ui.category_icon(product.get("category")))}</span>'
            f'<div class="item-main"><div class="item-title">{escape(str(product.get("product_name") or row.product_id))}</div>'
            f'<div class="item-sub">{escape(platform.title()) if platform != "KHÁC" else ""}</div></div>'
            + ui.sparkline_html(row.history, color, "mini", "Diễn biến giá 14 ngày")
            + f'<div class="item-side"><b>{arrow} {ui.number(abs(row.change), 1)}%</b>'
            f"<span>{ui.number(row.last)} {escape(str(row.currency))}</span></div></div>"
        )
    st.markdown("".join(rows), unsafe_allow_html=True)
    st.caption("So giá ngày đầu với ngày cuối trong 14 ngày gần nhất.")


def _platform_panel(daily, incidents, platforms):
    """Share of reviews per platform, then the numbers side by side."""
    frame = daily.assign(
        platform=daily["product_id"].map(platforms).fillna("KHÁC"),
        count=pd.to_numeric(daily["review_count"], errors="coerce"),
        stars=pd.to_numeric(daily.get("avg_rating"), errors="coerce"),
    )
    frame["weighted"] = frame["stars"] * frame["count"]
    frame["rated"] = frame["count"].where(frame["stars"].notna())
    totals = frame.groupby("platform")[["count", "weighted", "rated"]].sum().sort_values("count", ascending=False)
    alerts = incidents["entity_id"].map(platforms).value_counts() if "entity_id" in incidents else {}
    colors = [ui.PLATFORM_COLORS.get(name, "#a9b6ca") for name in totals.index]
    figure = go.Figure(
        go.Pie(
            labels=[name.title() for name in totals.index],
            values=totals["count"],
            hole=0.68,
            sort=False,
            textinfo="percent",
            textposition="outside",
            textfont=dict(color="#e8edf5", size=13),
            marker=dict(colors=colors, line=dict(width=3, color="#15203a")),
            hovertemplate="<b>%{label}</b><br>%{value:,} đánh giá<extra></extra>",
        )
    )
    figure.add_annotation(
        text=f"<b>{len(totals)}</b><br>sàn", showarrow=False, font=dict(size=20, color="#e8edf5")
    )
    figure.update_layout(showlegend=False)
    ui.chart(figure, 230)
    body = "".join(
        f'<tr><th scope="row"><span class="dot" style="background:{color}"></span>{escape(name.title())}</th>'
        f"<td>{ui.number(row['count'])}</td>"
        f"<td>{ui.number(row['weighted'] / row['rated'], 2) + ' ★' if row['rated'] else '–'}</td>"
        f"<td>{ui.number(alerts.get(name, 0))}</td></tr>"
        for color, (name, row) in zip(colors, totals.iterrows())
    )
    st.markdown(
        '<table class="platform-table"><thead><tr><th>Sàn</th><th>Đánh giá</th><th>Điểm</th><th>Cảnh báo</th></tr></thead>'
        f"<tbody>{body}</tbody></table>",
        unsafe_allow_html=True,
    )


def latest_reviews(reviews, limit=4):
    """Newest dated reviews with a text, one per distinct wording."""
    if reviews.empty or not {"review_text", "review_date", "product_id"}.issubset(reviews):
        return reviews.iloc[0:0]
    when = pd.to_datetime(reviews["review_date"], utc=True, errors="coerce", format="mixed")
    text = reviews["review_text"].fillna("").astype(str).str.strip()
    shown = reviews.assign(_when=when, _text=text).loc[when.notna() & text.ne("")]
    return shown.sort_values("_when", ascending=False, kind="stable").drop_duplicates("_text").head(limit)


def _latest_reviews(shown, products):
    names = products.set_index("product_id")["product_name"] if "product_name" in products else {}
    cards = []
    for _, row in shown.iterrows():
        rating = pd.to_numeric(row.get("rating"), errors="coerce")
        filled = 0 if pd.isna(rating) else int(min(5, max(0, round(rating))))
        stars = (
            f'<div class="stars" role="img" aria-label="{filled} trên 5 sao">{"★" * filled}<i>{"★" * (5 - filled)}</i></div>'
            if filled
            else ""
        )
        cards.append(
            f'<div class="quote">{stars}<p>{escape(row["_text"])}</p>'
            f"<small>{escape(str(names.get(row['product_id'], row['product_id'])))} · {ui.day(row['_when'])}</small></div>"
        )
    st.markdown(f'<div class="quote-grid">{"".join(cards)}</div>', unsafe_allow_html=True)


def _reviews_chart(daily, platforms):
    if daily.empty or not {"date", "review_count", "product_id"}.issubset(daily):
        ui.empty_state("Chưa có đánh giá theo ngày", "Biểu đồ sẽ hiện khi có đánh giá kèm ngày.", "show_chart")
        return
    window = (
        st.segmented_control(
            "Khoảng thời gian", list(WINDOWS), default="Toàn bộ", key="home_time_window", label_visibility="collapsed"
        )
        or "Toàn bộ"
    )
    shown = _recent(daily, window)
    buckets, date_format, unit = ui.time_buckets(shown["date"])
    shown = shown.assign(date=buckets, platform=shown["product_id"].map(platforms).fillna("KHÁC"))
    grouped = shown.groupby(["date", "platform"], as_index=False)["review_count"].sum().sort_values("date")
    figure = go.Figure()
    for name in [n for n in [*ui.PLATFORM_COLORS, "KHÁC"] if n in set(grouped["platform"])]:
        part = grouped.loc[grouped["platform"].eq(name)]
        figure.add_bar(
            x=part["date"],
            y=part["review_count"],
            name=name.title(),
            marker_color=ui.PLATFORM_COLORS.get(name, "#a9b6ca"),
        )
    totals = grouped.groupby("date")["review_count"].sum()
    figure.add_annotation(
        x=totals.idxmax(),
        y=totals.max(),
        text=f"{unit.capitalize()} nhiều nhất: {ui.number(totals.max())}",
        showarrow=True,
        arrowhead=0,
        arrowcolor="#a9b6ca",
        ay=-28,
        font=dict(color="#e8edf5"),
    )
    figure.update_layout(barmode="stack", bargap=0.2, hovermode="x unified", showlegend=True)
    figure.update_traces(marker_line=dict(width=1, color="#15203a"))
    ui.chart(figure, 380, date_format=date_format)


def _products_to_watch(incidents, products):
    if incidents.empty:
        ui.empty_state("Chưa có cảnh báo", "Sản phẩm có biến động lạ sẽ xuất hiện tại đây.", "notifications")
        return
    known = products.set_index("product_id") if "product_id" in products else pd.DataFrame()
    recent = incidents.assign(_time=pd.to_datetime(incidents["timestamp"], utc=True, errors="coerce"))
    recent = recent.sort_values("_time", na_position="first")
    ranked = (
        recent.groupby("entity_id")
        .agg(count=("event_id", "count"), kind=("anomaly_type", "last"), time=("_time", "max"))
        .sort_values(["count", "time"], ascending=False)
        .head(5)
    )
    rows = []
    for product_id, row in ranked.iterrows():
        product = known.loc[product_id] if product_id in known.index else {}
        details = [ui.ANOMALY_LABELS.get(row["kind"], str(row["kind"])), ui.day(row["time"])]
        platform = _platform(product_id, product.get("subcategory"), product.get("source_name"))
        if platform != "KHÁC":
            details.insert(0, platform.title())
        rows.append(
            ui.item_row_html(
                ui.category_icon(product.get("category")),
                product.get("product_name") or product_id,
                " · ".join(d for d in details if d),
                f"{row['count']} cảnh báo",
            )
        )
    st.markdown("".join(rows), unsafe_allow_html=True)


def _top_categories(categories):
    if categories.empty or not {"category", "review_count"}.issubset(categories):
        ui.empty_state("Chưa có ngành hàng", "Danh sách sẽ hiện khi có đánh giá theo ngành hàng.", "category")
        return
    top = categories.groupby("category")["review_count"].sum().sort_values(ascending=False).head(6)
    largest = max(top.max(), 1)
    st.markdown(
        "".join(
            ui.bar_row_html(ui.category_icon(name), name, ui.number(count), count / largest)
            for name, count in top.items()
        ),
        unsafe_allow_html=True,
    )


def _advice_lists(products, results):
    """Three short lists that answer the shopper before any statistics."""
    known = products.drop_duplicates("product_id")
    verdicts = known["product_id"].map(lambda key: results[key]["verdict"])
    spiked = known["product_id"].map(lambda key: bool(results[key]["price"]["spike"]))
    too_cheap = known["product_id"].map(lambda key: results[key]["price"]["status"] == "too_cheap")

    def top(frame, count=4):
        order = advice.ranked(frame, results)
        return known.set_index("product_id", drop=False).loc[order].drop_duplicates("product_name")["product_id"].tolist()[:count]

    groups = [
        ("Đáng mua lúc này", "buy", "good", top(known.loc[verdicts.eq("buy")])),
        ("Nên chờ giá xuống", "wait", "bad", top(known.loc[verdicts.eq("wait")])),
        # Fake sales, odd prices and odd reviews side by side, so one kind does not hide the others
        (
            "Dấu hiệu đáng ngờ",
            "caution",
            "bad",
            top(known.loc[spiked & verdicts.ne("caution")], 1)
            + top(known.loc[too_cheap], 1)
            + top(known.loc[verdicts.eq("caution") & ~too_cheap], 2),
        ),
    ]
    if not any(ids for *_, ids in groups):
        return
    for column, (heading, key, tone, ids) in zip(st.columns(3), groups):
        with column, ui.card(f"advice-{key}"):
            st.subheader(heading)
            if ids:
                advice.rows(ids, products, results, key, tone)
            else:
                ui.empty_state("Chưa có sản phẩm nào", "Danh sách sẽ hiện khi có đủ giá và đánh giá.", "shopping_cart")


def _features(routes):
    """The three questions this site answers that a shop does not."""
    for column, (key, icon, title, text) in zip(
        st.columns(3),
        (
            ("time-machine", "history", "Cỗ máy thời gian", "Quay về ngày cũ, xem hệ thống khuyên đúng hay sai."),
            ("review-network", "hub", "Mạng đánh giá ảo", "Tìm nhóm tài khoản cùng nhau khen hoặc chê."),
            ("ask", "forum", "Hỏi người đã mua", "Đặt câu hỏi, đếm người khen và người chê."),
        ),
    ):
        with column, ui.card(f"feature-{key}"), st.container(key=f"open-feature-{key}"):
            st.markdown(ui.item_row_html(icon, title, text), unsafe_allow_html=True)
            st.page_link(routes[key], label=f"Mở {title}", width="stretch")


def render_home():
    from dashboard.navigation import page_groups

    routes = {key: page for _, pages in page_groups() for key, page in pages}
    aside = ui.setup_page(
        "Bạn định mua gì?", "Xem giá có thật sự tốt, người mua khen chê gì, và nên mua hay nên chờ.", "home", aside=True
    )
    wanted = aside.text_input(
        "Tìm nhanh", key="home_search", placeholder="Tìm sản phẩm, ví dụ: iphone", icon=":material/search:",
        label_visibility="collapsed", max_chars=500,
    )
    if wanted.strip():
        st.session_state["search_text"] = wanted.strip()
        st.switch_page(routes["search"])

    with ui.warehouse() as db:
        kpis = db.get_kpi_summary()
        products, _, results = advice.load(db)
        daily = db.get_product_daily_stats()
        categories = db.get_category_daily_stats()
        incidents = db.get_anomaly_events()
        prices = db.get_price_daily_stats()
        recent = latest_reviews(db.read_table("reviews", order_by="review_date", limit=300))

    if not products.empty:
        _features(routes)
        _advice_lists(products, results)
        st.header("Toàn cảnh thị trường", anchor=False)

    platforms = {}
    if "product_id" in products:
        blank = pd.Series("", index=products.index)
        platforms = {
            product_id: _platform(product_id, subcategory, source)
            for product_id, subcategory, source in zip(
                products["product_id"], products.get("subcategory", blank), products.get("source_name", blank)
            )
        }
    present = [name for name in ui.PLATFORM_COLORS if name in platforms.values()]
    names = [name.title() for name in present]

    has_daily = not daily.empty and {"date", "review_count", "product_id"}.issubset(daily)
    volume = _trend(daily, "date", "review_count") if has_daily else pd.Series(dtype=float)
    stars = pd.Series(dtype=float)
    if has_daily and "avg_rating" in daily:
        rated = daily.dropna(subset=["avg_rating"])
        weighted = rated.assign(_stars=pd.to_numeric(rated["avg_rating"]) * pd.to_numeric(rated["review_count"]))
        stars = _trend(weighted, "date", "_stars") / _trend(rated, "date", "review_count")
    alerts = incidents.assign(_one=1).dropna(subset=["timestamp"]) if "timestamp" in incidents else pd.DataFrame()
    counts = pd.Series(list(platforms.values()), dtype=object).value_counts()
    split = "".join(
        f'<i style="flex:{counts[name]};background:{ui.PLATFORM_COLORS[name]}" title="{name.title()}: {counts[name]}"></i>'
        for name in present
    )
    versus = "so với 7 ngày trước đó"
    review_change = weekly_change(daily, "date", "review_count") if has_daily else None
    alert_change = weekly_change(alerts, "timestamp", "_one")
    ui.metrics(
        [
            (
                "Sản phẩm",
                ui.number(kpis["total_products"]),
                f"Trên {', '.join(names)}" if names else "Đang theo dõi",
                None,
                {"visual": f'<div class="split">{split}</div>' if split else ""},
            ),
            (
                "Đánh giá",
                ui.number(kpis["total_reviews"]),
                versus if review_change else "Trên tất cả sản phẩm",
                None,
                {"delta": review_change, "visual": ui.sparkline_html(volume, "#00a888")},
            ),
            (
                "Điểm trung bình",
                ui.number(kpis["avg_rating"], 2),
                "Trên thang 5 sao",
                None,
                {"visual": ui.sparkline_html(stars, "#9887ef")},
            ),
            (
                "Cảnh báo",
                ui.number(len(incidents)),
                versus if alert_change else "Biến động lạ về giá và đánh giá",
                "rose",
                {
                    "delta": alert_change,
                    "visual": ui.sparkline_html(_trend(alerts, "timestamp", "_one"), "#e76624"),
                },
            ),
        ]
    )

    compare = has_daily and len(present) > 1
    left, right = st.columns([2.1, 1]) if compare else (st.container(), None)
    with left, ui.card("reviews"):
        st.subheader("Lượt đánh giá theo thời gian")
        _reviews_chart(daily, platforms)
    if compare:
        with right, ui.card("platforms"):
            st.subheader("So sánh các sàn")
            _platform_panel(daily, incidents, platforms)

    moves = price_moves(prices)
    first, second, third = st.columns(3)
    with first, ui.card("watch"):
        st.subheader("Sản phẩm cần chú ý")
        _products_to_watch(incidents, products)
        st.page_link(routes["anomalies"], label="Xem tất cả cảnh báo", icon=":material/arrow_forward:")
    with second, ui.card("prices"):
        st.subheader("Giá thay đổi nhiều nhất")
        _price_movers(moves, products)
    with third, ui.card("categories"):
        st.subheader("Ngành hàng được đánh giá nhiều")
        _top_categories(categories)
        st.page_link(routes["products"], label="Xem sản phẩm", icon=":material/arrow_forward:")

    if not recent.empty:
        with ui.card("latest"):
            st.subheader("Khách vừa nói gì")
            _latest_reviews(recent, products)
            st.page_link(routes["reviews"], label="Đọc tất cả đánh giá", icon=":material/arrow_forward:")

    if kpis["avg_dq_score"] is not None:
        st.markdown(
            f'<div class="source-line">{ui.icon_html("verified_user")}'
            f"Dữ liệu đạt {ui.number(kpis['avg_dq_score'], 1)}% yêu cầu kiểm tra chất lượng</div>",
            unsafe_allow_html=True,
        )
