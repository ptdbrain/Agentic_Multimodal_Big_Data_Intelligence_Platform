"""Reads what the Spark job `spark.analytics.shopping_insights` prepared: what the price advice said on past days."""

import os
from contextlib import closing
from html import escape

import pandas as pd
import streamlit as st

from dashboard import ui

SCHEMA = "shopping_insights"
SOURCES = {"all": "Tất cả", "marketplace": "Dữ liệu thật", "simulation": "Mô phỏng"}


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
