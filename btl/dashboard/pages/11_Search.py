"""Dataset-bound full-text search against a verified immutable Elasticsearch generation."""

import hashlib, json
import pandas as pd
import streamlit as st
from dashboard import advice, ui
from serving.search import search_snapshot

RESULT_COLUMNS = {
    "products": ["product_name", "brand", "category", "price", "currency", "source_url"],
    "reviews": ["rating", "review_title", "review_text", "review_date"],
    "articles": ["title", "source_name", "published_at", "source_url"],
}

ui.setup_page("Tìm kiếm", "Tìm trong toàn bộ sản phẩm, đánh giá và bài viết.", "search")
entity = st.radio(
    "Tìm trong",
    ["products", "reviews", "articles"],
    format_func=lambda x: {"products": "Sản phẩm", "reviews": "Đánh giá", "articles": "Bài viết"}[x],
    key="search_entity",
    horizontal=True,
)
with ui.warehouse(kind="web" if entity == "articles" else "commerce") as sources:
    if not hasattr(sources, "context"):
        ui.empty_state("Chưa bật tìm kiếm", "Tính năng này cần được quản trị viên cấu hình.")
        st.stop()
    binding = sources.context.resolve(entity)
    db = sources._db(entity)
    if not db._columns("search_jobs"):
        ui.empty_state(
            "Chưa tìm kiếm được", "Dữ liệu của nguồn này chưa được chuẩn bị cho tìm kiếm."
        )
        st.stop()
    jobs = db.read_table("search_jobs")
    published = db.read_table("serving_generation")
    results = advice.load(sources)[2] if entity == "products" else {}
    candidates = jobs.loc[jobs["entity_kind"].eq(entity) & jobs["state"].eq("complete")].sort_values(
        "completed_at", ascending=False
    )
if candidates.empty:
    ui.empty_state(
        "Chỉ mục chưa sẵn sàng", "Dữ liệu đang được chuẩn bị cho tìm kiếm. Hãy quay lại sau ít phút."
    )
    with st.expander("Chi tiết kỹ thuật"):
        ui.table(jobs, ["entity_kind", "generation", "state", "attempts", "error_kind"])
    st.stop()
job = candidates.iloc[0]
if not published.empty and str(job["generation"]) != str(published.iloc[0]["generation"]):
    st.warning(
        "Có dữ liệu mới hơn nhưng chưa tìm kiếm được. Kết quả bên dưới lấy từ lần cập nhật trước."
    )
controls = ui.card("controls")
query = controls.text_input("Từ khóa", key="search_text", placeholder="Ví dụ: iphone, sạc nhanh", max_chars=500)
a, b = controls.columns(2) if entity != "articles" else (None, None)
brand = a.text_input("Thương hiệu (không bắt buộc)", key="search_brand", placeholder="Ví dụ: Apple") if entity == "products" else ""
minimum_raw = (
    b.number_input("Số sao từ (0 là tất cả)", min_value=0.0, max_value=5.0, value=0.0, step=0.5, key="search_minimum")
    if entity == "reviews"
    else None
)
minimum = float(minimum_raw) if (minimum_raw is not None and float(minimum_raw) >= 1.0) else None
filters = {"brand": brand} if brand.strip() else {}
target_index = f"sentinel-{binding.id}-{entity}-read"
fingerprint = hashlib.sha256(
    json.dumps([binding.id, entity, target_index, str(job["generation"]), query, filters, minimum], sort_keys=True).encode()
).hexdigest()
if st.session_state.get("search_fingerprint") != fingerprint:
    st.session_state["search_fingerprint"] = fingerprint
    st.session_state["search_cursors"] = [None]
    st.session_state["search_page"] = 0
page = st.session_state["search_page"]
cursors = st.session_state["search_cursors"]
try:
    result = search_snapshot(
        binding,
        entity,
        target_index,
        str(job["generation"]),
        query,
        filters=filters,
        min_rating=minimum,
        after=cursors[page],
    )
except Exception:
    st.error("Chưa tìm kiếm được lúc này. Hãy thử lại sau ít phút.")
    st.stop()
st.markdown(f"**{ui.number(result['total'])} kết quả** · trang {page + 1}")
frame = pd.DataFrame(result["records"])
if frame.empty:
    ui.empty_state("Không tìm thấy kết quả", "Thử từ khác hoặc bỏ bớt điều kiện.", "search_off")
else:
    frame = frame[[name for name in frame if not name.startswith("__")]]
    for name in ("price", "rating"):
        if name in frame:
            frame[name] = pd.to_numeric(frame[name], errors="coerce")
    if entity == "products":
        advice.cards(frame.drop(columns="avg_rating", errors="ignore"), results, "found")
    else:
        ui.table(frame, RESULT_COLUMNS[entity], detail=list(frame))
    ui.download(frame, "ket-qua-tim-kiem-trang.csv")
previous, next_column, _ = st.columns([1, 1, 4])
if previous.button("Trang trước", disabled=page == 0, key="search_previous"):
    st.session_state["search_page"] = page - 1
    st.rerun()
if next_column.button(
    "Trang sau", disabled=not result["next_after"] or (page + 1) * 20 >= result["total"], key="search_next"
):
    if len(cursors) == page + 1:
        cursors.append(result["next_after"])
    else:
        cursors[page + 1] = result["next_after"]
    st.session_state["search_page"] = page + 1
    st.rerun()
