"""Reads what the Spark job `spark.analytics.shopping_insights` prepared: replayed advice, account rings, review pieces."""

import os
import re
from contextlib import closing
from html import escape

import numpy as np
import pandas as pd
import streamlit as st

from dashboard import advice, ui
from dashboard.experience import search_text

SCHEMA = "shopping_insights"
SOURCES = {"all": "Tất cả", "marketplace": "Dữ liệu thật", "simulation": "Mô phỏng"}
# Words of a question that say nothing about what is being asked
FILLER = set(
    "co khong ko k duoc hay la gi the nao nhu sao cho cua va thi ma nay do kia may san pham dung nguoi mua nhieu it "
    "lam bao toi minh ban hoi ve voi tren trong khi nen can on tot xau rat qua hon con cai chiec loai hang van da se "
    "dang neu tu den mot hai ba ngay ca biet khen che".split()
)


def _connect():
    """The insights live beside the datasets, in their own schema of the same database."""
    registry_path = os.environ.get("SERVING_DATASETS_CONFIG")
    if registry_path:
        import psycopg2

        from serving.registry import DatasetRegistry

        for binding in DatasetRegistry.load(registry_path).datasets.values():
            if binding.kind == "commerce" and binding.sqlite_path is None:
                return psycopg2.connect(**{**binding.connection, "options": f"-c search_path={SCHEMA}"})
    from database.warehouse import WarehouseManager

    return WarehouseManager()._conn


def _query(sql):
    with closing(_connect()) as connection, closing(connection.cursor()) as cursor:
        cursor.execute(sql)
        return pd.DataFrame(cursor.fetchall(), columns=[column[0] for column in cursor.description])


def runs():
    """One row per dataset, or nothing while the job has never run."""
    try:
        return _query("SELECT * FROM insight_runs")
    except Exception as error:
        if "insight_runs" in str(error):  # the table does not exist yet
            return pd.DataFrame()
        raise


# Shared by every visitor and never changed by a page, so one copy is enough
@st.cache_resource(max_entries=8, show_spinner="Đang mở kết quả tính sẵn…")
def _table(name, computed_at):
    return _query(f"SELECT * FROM {name}")


def open_page(*names):
    """The wanted tables; stops the page with an explanation when they were never computed."""
    known = runs()
    if known.empty:
        ui.empty_state(
            "Chưa có kết quả tính sẵn",
            "Phần này cần chạy tác vụ Spark shopping_insights một lần trước khi xem.",
            "hourglass_empty",
        )
        st.stop()
    real = " và ".join(SOURCES[g].lower() for g in SOURCES if g in set(known["source_group"]))
    st.markdown(
        f'<div class="source-line"><span class="badge simulation">Gộp {escape(real)}</span>'
        f"<span>Tính bằng Spark ngày {ui.day(known['computed_at'].max())} từ {ui.number(known['reviews'].sum())} đánh giá "
        f"và {ui.number(known['prices'].sum())} giá theo ngày</span></div>",
        unsafe_allow_html=True,
    )
    return [_table(name, known["computed_at"].max()) for name in names]


def ring_notice(dataset_id, product_id):
    """How the suspicious accounts changed this product's stars, or None."""
    known = runs()
    if known.empty:
        return None
    rows = _table("ring_products", known["computed_at"].max())
    rows = rows.loc[rows["product_id"].eq(product_id) & rows["dataset_id"].eq(dataset_id)]
    return None if rows.empty else rows.sort_values("ring_reviews", ascending=False).iloc[0]


def source_filter(frame, key):
    """Real and simulated rows together by default; one click shows either alone."""
    choice = st.segmented_control(
        "Nguồn", list(SOURCES), format_func=SOURCES.get, default="all", key=key, label_visibility="collapsed"
    )
    return frame if choice in (None, "all") else frame.loc[frame["source_group"].eq(choice)]


def source_name(group):
    return "Thật" if group == "marketplace" else "Mô phỏng"


def shop(product_id):
    return (ui.platform_name(product_id) or "").title()


def scores(history):
    """Per advice: how often it was right, and how often the same claim holds on any day without advice."""
    later = history.dropna(subset=["later_price"])
    cheaper = later["later_price"] < later["price"] * 0.98
    rows = []
    for verdict, chance in (("buy", 1 - cheaper.mean()), ("wait", cheaper.mean())):
        judged = later.loc[later["verdict"].eq(verdict) & later["correct"].notna()]
        rows.append(
            {
                "verdict": verdict,
                "count": len(judged),
                "right": judged["correct"].astype(float).mean() if len(judged) else None,
                "chance": chance if len(later) else None,
                "change": (judged["later_price"] / judged["price"] - 1).mean() if len(judged) else None,
            }
        )
    return pd.DataFrame(rows).set_index("verdict")


def answer(parts, question):
    """(aspects asked about, matching pieces best first). Counts nothing that the reviews do not say."""
    aspects = advice.aspects_in(question)
    words = {w for w in re.findall(r"\w+", search_text(question)) if w not in FILLER and len(w) > 1}
    if aspects:
        pattern = "|".join(re.escape(aspect) for aspect in aspects)
        found = parts.loc[parts["aspects"].fillna("").str.split("|").map(lambda own: any(a in own for a in aspects))]
        words -= set(re.findall(r"\w+", search_text(pattern)))
    elif words:
        found = parts
    else:
        return [], parts.iloc[:0]
    pieces = found["part"].map(lambda text: set(re.findall(r"\w+", search_text(text))))
    # A rare word tells more about the question than a common one
    weight = {w: np.log(len(found) / n) + 0.1 for w in words if (n := pieces.map(lambda own, w=w: w in own).sum())}
    score = pieces.map(lambda own: sum(value for w, value in weight.items() if w in own))
    found = found.assign(score=score.astype(float))
    if not aspects:
        # Without a known topic every word that carries meaning has to be there
        found = found.loc[pieces.map(lambda own: bool(weight) and words <= own)]
    return aspects, found.sort_values(["score", "day"], ascending=False)
