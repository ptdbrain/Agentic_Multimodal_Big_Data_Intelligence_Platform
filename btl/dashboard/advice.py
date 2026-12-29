"""Turns price history and reviews into a buying verdict with reasons. Missing evidence is said, never guessed."""

import re
from html import escape

import pandas as pd
import streamlit as st

from dashboard import ui

VERDICTS = {  # label, icon, one-line meaning
    "buy": ("Nên mua", "check_circle", "Giá đang thấp hơn thường ngày và người mua hài lòng."),
    "ok": ("Có thể mua", "thumb_up", "Không có gì đáng ngại, nhưng cũng không phải giá đặc biệt tốt."),
    "wait": ("Nên chờ", "schedule", "Giá đang cao hơn thường ngày. Nếu không gấp, hãy chờ giá xuống."),
    "caution": ("Nên cẩn thận", "warning", "Có dấu hiệu cần kiểm tra kỹ trước khi đặt hàng."),
    "unknown": ("Chưa đủ dữ liệu", "help", "Chưa có đủ giá hoặc đánh giá để đưa ra lời khuyên."),
}
MIN_DAYS, MIN_RATINGS = 7, 15
ASPECTS = {
    "Pin": r"pin",
    "Sạc": r"sạc",
    "Camera": r"camera|chụp|quay video",
    "Màn hình": r"màn hình",
    "Hiệu năng": r"mượt|giật|lag|hiệu năng",
    "Nhiệt độ, quạt": r"nóng|mát|quạt",
    "Âm thanh": r"âm thanh|loa|bass",
    "Chống ồn": r"chống ồn",
    "Bàn phím": r"bàn phím|touchpad|phím",
    "Đeo, cầm": r"đeo|cầm",
    "Hoàn thiện": r"hoàn thiện|thiết kế",
    "Kết nối": r"kết nối",
    "Đo sức khỏe": r"nhịp tim|giấc ngủ|quãng đường|bước chân",
    "Giá": r"(?<!đánh )(?<!đợt giảm )giá(?! trị)",
    "Giao hàng": r"giao hàng|đóng gói",
    "Người bán": r"shop|người bán|bảo hành",
}
ASPECTS = {name: re.compile(rf"\b(?:{words})\b") for name, words in ASPECTS.items()}
TURN_BAD = re.compile(r"\b(?:điểm trừ|tiếc là|mỗi tội|chỉ có điều|nhưng|tuy nhiên)\b")
TURN_GOOD = re.compile(r"\b(?:được cái|bù lại|điểm cộng)\b")


def _percent(value):
    return f"{ui.number(abs(value) * 100)}%"


def price_view(prices, currency):
    """Newest price against the usual one: the median of the last 30 days in the product's own currency."""
    empty = {
        "status": "unknown",
        "current": None,
        "usual": None,
        "low": None,
        "high": None,
        "days": 0,
        "spike": None,
        "history": None,
    }
    if prices.empty or not currency or pd.isna(currency):
        return empty
    frame = pd.DataFrame(
        {
            "date": pd.to_datetime(prices["date"], utc=True, errors="coerce"),
            "price": pd.to_numeric(prices["avg_price"], errors="coerce"),
        }
    ).loc[prices["currency"].eq(currency)]
    history = frame.dropna().query("price > 0").groupby("date")["price"].mean().sort_index()
    if history.empty:
        return empty
    history = history.loc[history.index > history.index[-1] - pd.Timedelta(days=30)]
    current, usual = float(history.iloc[-1]), float(history.median())
    view = {
        **empty,
        "current": current,
        "usual": usual,
        "low": float(history.min()),
        "high": float(history.max()),
        "days": len(history),
        "history": history,
    }
    if len(history) < MIN_DAYS:
        return view
    ratio = current / usual
    view["status"] = "too_cheap" if ratio < 0.6 else "good" if ratio <= 0.95 else "high" if ratio >= 1.05 else "normal"
    recent_high = float(history.loc[history.index > history.index[-1] - pd.Timedelta(days=14)].max())
    if view["status"] == "normal" and recent_high >= 1.08 * usual and current <= 0.95 * recent_high:
        view["spike"] = recent_high
    return view


def review_view(reviews):
    """Average, one-week drop and one-day bursts of the same stars."""
    view = {"count": 0, "average": None, "drop": None, "burst": None}
    if reviews.empty:
        return view
    frame = pd.DataFrame(
        {
            "stars": pd.to_numeric(reviews["rating"], errors="coerce"),
            "day": pd.to_datetime(reviews["review_date"], utc=True, errors="coerce", format="mixed").dt.floor("D"),
        }
    )
    frame = frame.loc[frame["stars"].between(1, 5)]
    view["count"] = len(frame)
    if frame.empty:
        return view
    view["average"] = float(frame["stars"].mean())
    dated = frame.dropna(subset=["day"])
    per_day = dated.groupby("day")["stars"].agg(["size", "mean"])
    if per_day.empty:
        return view
    largest = per_day.sort_values("size").iloc[-1]
    if largest["size"] >= max(15, 5 * per_day["size"].median()):
        same_day = dated.loc[dated["day"].eq(largest.name), "stars"]
        for stars, matching in ((5, same_day.eq(5)), (1, same_day.le(2))):
            if matching.mean() >= 0.8:
                rest = dated.loc[dated["day"].ne(largest.name), "stars"]
                view["burst"] = {
                    "stars": stars,
                    "count": int(matching.sum()),
                    "day": largest.name,
                    "rest": float(rest.mean()) if len(rest) else None,
                }
    latest = dated["day"].gt(dated["day"].max() - pd.Timedelta(days=7))
    # A burst is reported on its own and would hide or fake a trend here
    if not view["burst"] and latest.sum() >= 5 and (~latest).sum() >= 10:
        view["drop"] = float(dated.loc[~latest, "stars"].mean() - dated.loc[latest, "stars"].mean())
    return view


def advise(prices, reviews, currency):
    """{verdict, reasons, price, reviews}; every reason is (good|bad|info, sentence)."""
    price, opinion = price_view(prices, currency), review_view(reviews)
    reasons, worrying = [], False

    def money(value):
        return f"{ui.number(value)} {currency}"

    status = price["status"]
    if status == "unknown":
        reasons.append(("info", f"Mới có {price['days']} ngày có giá, chưa đủ để biết giá này đắt hay rẻ."))
    else:
        gap = price["current"] / price["usual"] - 1
        usual = f"giá thường ngày ({money(price['usual'])})"
        if status == "good":
            reasons.append(("good", f"Rẻ hơn {_percent(gap)} so với {usual}."))
        elif status == "high":
            reasons.append(("bad", f"Đắt hơn {_percent(gap)} so với {usual}."))
        elif status == "too_cheap":
            worrying = True
            reasons.append(
                ("bad", f"Rẻ hơn tới {_percent(gap)} so với {usual}. Hãy kiểm tra kỹ người bán và tình trạng hàng.")
            )
        elif price["spike"]:
            reasons.append(
                ("bad", f"Giá từng bị đẩy lên {money(price['spike'])} rồi về mức cũ: đây không phải giảm thật.")
            )
        else:
            reasons.append(("info", f"Giá đang ở mức thường ngày ({money(price['usual'])})."))

    burst = opinion["burst"]
    if opinion["count"] < MIN_RATINGS:
        reasons.append(("info", f"Mới có {opinion['count']} lượt chấm điểm, chưa đủ để tin vào điểm trung bình."))
    else:
        average = opinion["average"]
        tone = "good" if average >= 4 else "bad" if average < 3.5 else "info"
        reasons.append(
            (tone, f"Người mua chấm {ui.number(average, 1)} trên 5 sao, từ {ui.number(opinion['count'])} lượt.")
        )
        worrying |= average < 3.5 and not burst
        if opinion["drop"] is not None and opinion["drop"] >= 0.6:
            worrying = True
            reasons.append(("bad", f"Điểm 7 ngày gần nhất thấp hơn trước {ui.number(opinion['drop'], 1)} sao."))
    if burst:
        worrying = True
        rest = f" Không tính ngày đó, điểm là {ui.number(burst['rest'], 1)} sao." if burst["rest"] else ""
        kind = "5 sao" if burst["stars"] == 5 else "1–2 sao"
        why = "có thể là đánh giá ảo" if burst["stars"] == 5 else "có thể do lô hàng lỗi hoặc bị chơi xấu"
        reasons.append(("bad", f"{burst['count']} đánh giá {kind} dồn vào ngày {ui.day(burst['day'])}, {why}.{rest}"))

    if worrying:
        verdict = "caution"
    elif status == "unknown" or opinion["count"] < MIN_RATINGS:
        verdict = "unknown"
    elif status == "high":
        verdict = "wait"
    else:
        verdict = "buy" if status == "good" and opinion["average"] >= 4 else "ok"
    return {"verdict": verdict, "reasons": reasons, "price": price, "reviews": opinion}


def advise_all(products, prices, reviews):
    """Advice per product_id."""
    if "product_id" not in products:
        return {}
    by_price = dict(list(prices.groupby("product_id"))) if "product_id" in prices else {}
    by_review = dict(list(reviews.groupby("product_id"))) if "product_id" in reviews else {}
    return {
        row["product_id"]: advise(
            by_price.get(row["product_id"], prices.iloc[:0]),
            by_review.get(row["product_id"], reviews.iloc[:0]),
            row.get("currency"),
        )
        for row in products.to_dict("records")
    }


def review_parts(stars, text):
    """Pieces of one review as (sentence, piece, liked); `liked` is None when neither stars nor words tell."""
    # shortcut: fixed Vietnamese keywords and turn words, switch to a trained model when real reviews outgrow them
    mixed = bool(TURN_BAD.search(text.lower()))
    for sentence in re.split(r"[.!?\n;]+", text):
        lowered = sentence.lower()
        turn_bad, turn_good = TURN_BAD.search(lowered), TURN_GOOD.search(lowered)
        # Three stars say nothing by themselves; next to a "but" the other sentences are the praise
        usual = bool(stars > 3) if stars != 3 else (True if mixed else None)
        if turn_bad:
            parts = [(sentence[: turn_bad.start()], True), (sentence[turn_bad.start() :], False)]
        elif turn_good:
            parts = [(sentence[: turn_good.start()], False), (sentence[turn_good.start() :], True)]
        else:
            parts = [(sentence, usual)]
        for part, liked in parts:
            if part.strip():
                yield sentence.strip(), part.strip(), liked


def aspects_in(text):
    lowered = text.lower()
    return [aspect for aspect, pattern in ASPECTS.items() if pattern.search(lowered)]


def opinions(reviews):
    """What buyers praise and complain about: two lists of {aspect, count, quote}, most mentioned first."""
    found = {True: {}, False: {}}
    for stars, text in zip(
        pd.to_numeric(reviews["rating"], errors="coerce"), reviews["review_text"].fillna("").astype(str)
    ):
        if pd.isna(stars):
            continue
        seen = set()
        for sentence, part, liked in review_parts(stars, text):
            for aspect in aspects_in(part) if liked is not None else []:
                if (aspect, liked) not in seen:
                    seen.add((aspect, liked))
                    entry = found[liked].setdefault(aspect, {"aspect": aspect, "count": 0, "quote": sentence})
                    entry["count"] += 1
    return tuple(sorted(found[side].values(), key=lambda entry: -entry["count"]) for side in (True, False))


@st.cache_data(max_entries=4, show_spinner="Đang so sánh giá và đánh giá…")
def _cached(dataset, generation, _build):
    return _build()


def load(db):
    """(products, reviews, advice per product_id) of the selected dataset, computed once per published generation."""

    def build():
        products = db.read_table("products")
        wanted = ["product_id", "rating", "review_text", "review_date"]
        reviews = db.read_table("reviews").reindex(columns=wanted)
        return products, reviews, advise_all(products, db.get_price_daily_stats(), reviews)

    published = [item for item in db.publication_metadata() if item["generation"]] if hasattr(db, "context") else []
    dataset = db.context.resolve("products").id if published else None
    generation = next((item["generation"] for item in published if item["dataset_id"] == dataset), None)
    return _cached(dataset, generation, build) if generation else build()


def ranked(products, results):
    """Product ids, best advice first; inside one verdict the better price relative to its usual level comes first."""
    order = ["buy", "ok", "wait", "unknown", "caution"]

    def rank(product_id):
        price = results[product_id]["price"]
        return (
            order.index(results[product_id]["verdict"]),
            price["current"] / price["usual"] if price["usual"] else 9,
            product_id,
        )

    return sorted(products["product_id"], key=rank)


def badge(verdict) -> str:
    label, icon, _ = VERDICTS[verdict]
    return f'<span class="verdict {verdict}">{ui.icon_html(icon)}{label}</span>'


def linked(html, product_id, name, key, page="advice", **params):
    """Our own card or row where a click anywhere opens the advice, or another page, for that product."""
    from dashboard.navigation import page_groups

    target = next(target for _, pages in page_groups() for key_, target in pages if key_ == page)
    with st.container(key=f"open-{key}-{product_id}"):
        st.markdown(html, unsafe_allow_html=True)
        st.page_link(target, label=f"Mở: {name}", query_params={"id": str(product_id), **params}, width="stretch")


def cards(products, results, key):
    """Product cards with the verdict on them, each opening its advice."""
    with st.container(key=f"grid-{key}"):
        for row in products.drop(columns="source_url", errors="ignore").to_dict("records"):
            result = results.get(row["product_id"])
            tag = badge(result["verdict"]) if result else ""
            linked(ui.product_grid_html(pd.DataFrame([row]), tag), row["product_id"], row.get("product_name"), key)


def rows(product_ids, products, results, key, tone):
    """Compact list: product, where it is sold, the first reason of the given tone and the price."""
    known = products.drop_duplicates("product_id").set_index("product_id")
    for product_id in product_ids:
        product, result = known.loc[product_id], results[product_id]
        shop = ui.platform_name(product_id, product.get("subcategory"), product.get("source_name"))
        reason = next((text for kind, text in result["reasons"] if kind == tone), "")
        reason = re.sub(r" \([^)]*\)", "", reason)
        linked(
            ui.item_row_html(
                ui.category_icon(product.get("category")),
                product.get("product_name") or product_id,
                " · ".join(part for part in (shop and shop.title(), reason) if part),
            )
            + f'<div class="row-foot">{badge(result["verdict"])}<b>{ui.number(result["price"]["current"])} {escape(str(product.get("currency")))}</b></div>',
            product_id,
            product.get("product_name"),
            key,
        )
