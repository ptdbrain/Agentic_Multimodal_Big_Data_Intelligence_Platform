"""Read-only checksum verification of archived records and aggregate membership."""

import json
import pandas as pd
import streamlit as st
from dashboard import ui
from serving.lake import DatasetLake
from serving.lineage import trace_record, trace_aggregate, MART_GRAINS
from serving.store import ServingStore

ENTITY_LABELS = {"products": "Sản phẩm", "reviews": "Đánh giá", "prices": "Giá", "articles": "Bài viết"}
MART_LABELS = {
    "product_daily_stats": "Theo sản phẩm",
    "brand_daily_stats": "Theo thương hiệu",
    "category_daily_stats": "Theo ngành hàng",
    "price_daily_stats": "Theo giá",
    "article_daily_stats": "Theo bài viết",
}
ui.setup_page("Truy vết dữ liệu", "Kiểm tra một con số hay bản ghi được lấy từ đâu và có bị thay đổi không.", "lineage")
choose = ui.card("choose")
mode = choose.radio("Kiểu truy vết", ["Bản ghi", "Số liệu tổng hợp"], horizontal=True)
if mode == "Bản ghi":
    entity = choose.selectbox("Loại bản ghi", list(ENTITY_LABELS), format_func=ENTITY_LABELS.get)
else:
    mart = choose.selectbox("Bảng tổng hợp", list(MART_GRAINS), format_func=lambda m: MART_LABELS.get(m, m))
    entity = "articles" if mart == "article_daily_stats" else "prices" if mart == "price_daily_stats" else "reviews"
with ui.warehouse(kind="web" if entity == "articles" else "commerce") as sources:
    db = sources._db(entity) if hasattr(sources, "_db") else sources
    binding = getattr(db, "binding", None)
    if binding is None:
        ui.empty_state("Chưa truy vết được nguồn này", "Quản trị viên cần khai báo nơi lưu của bộ dữ liệu trước.")
        st.stop()
    receipts = db.read_table("publication_lineage", order_by="created_at", limit=100)
    if receipts.empty:
        ui.empty_state(
            "Chưa có thông tin truy vết", "Dữ liệu cũ không kèm bằng chứng nguồn gốc; cần một lần xuất dữ liệu mới."
        )
        st.stop()
    form = ui.card("form")
    generation = form.selectbox("Phiên xuất dữ liệu", receipts["generation"].tolist())
    if mode == "Bản ghi":
        record_id = form.text_input(
            "Mã bản ghi chính xác",
            max_chars=500,
            help="Mã sản phẩm, đánh giá và bài viết có trong tệp CSV tải từ trang tương ứng.",
        )
        page = form.number_input("Trang tệp gốc", min_value=1, value=1, step=1)
        form.caption("Mỗi trang kiểm tra tối đa 100 tệp gốc. Dữ liệu cũ thiếu bằng chứng sẽ được ghi là chưa xác định.")
        ready = bool(record_id.strip())
    else:
        a, b = form.columns(2)
        day = a.date_input("Ngày tổng hợp", format="DD/MM/YYYY").isoformat()
        dimension = MART_GRAINS[mart][1]
        value = b.text_input(ui.TABLE_LABELS.get(dimension, dimension), max_chars=500)
        page = form.number_input("Trang bản ghi đóng góp", min_value=1, value=1, step=1)
        ready = bool(value.strip())
        with form.expander("Xem các ngày và mã có sẵn"):
            ui.table(db.read_table(mart, order_by="date", limit=30), list(MART_GRAINS[mart]))
    if form.button("Kiểm tra bằng chứng", disabled=not ready):
        try:
            store, lake = ServingStore(db._conn, binding.id, binding.source_group), DatasetLake(binding)
            if mode == "Bản ghi":
                result = trace_record(
                    store,
                    lake,
                    generation,
                    entity,
                    record_id.strip(),
                    max_objects=100,
                    object_offset=(int(page) - 1) * 100,
                )
            else:
                result = trace_aggregate(
                    store,
                    lake,
                    generation,
                    mart,
                    {"date": day, dimension: value.strip()},
                    offset=(int(page) - 1) * 100,
                    limit=100,
                )
        except Exception as error:
            st.error(
                f"Không thể xác minh bằng chứng ({type(error).__name__}). Không hiển thị dữ liệu chưa được xác minh."
            )
        else:
            st.write("Kết quả:", result["status"])
            if mode == "Bản ghi":
                if result.get("truncated"):
                    st.info(
                        "Còn tệp chưa quét. Tăng số trang để tiếp tục; kết quả không đại diện cho toàn bộ lịch sử."
                    )
                if result.get("silver_record") is not None:
                    with st.expander("Bản ghi sau khi làm sạch"):
                        st.json(json.dumps(result["silver_record"], default=str, ensure_ascii=False))
                for row in result["records"][:100]:
                    with st.expander(f"{row['object_path']} · bản ghi {row['record_index']}"):
                        st.code(row["object_sha256"], language=None)
                        st.json(row["payload"])
                frame = pd.DataFrame(
                    [{**row, "payload": json.dumps(row["payload"], ensure_ascii=False)} for row in result["records"]]
                )
                with st.expander("Bằng chứng ở từng bước xử lý"):
                    st.json(result.get("receipt", {}))
            else:
                st.caption(
                    f"Tổng thành viên đã đối soát: {result.get('total_members', 'Chưa xác định')} · Trang {page}"
                )
                frame = pd.DataFrame(result.get("records", []))
                ui.table(frame)
                st.json(json.dumps(result.get("checks", {}), default=str, ensure_ascii=False))
                if result.get("unchecked_fields"):
                    st.info("Các trường chưa đối soát được: " + ", ".join(result["unchecked_fields"]))
                with st.expander("Điều kiện chọn và công thức đối soát"):
                    st.json(json.dumps(result.get("recipe", {}), default=str, ensure_ascii=False))
                    st.code(result.get("recipe_sha256", ""), language=None)
                st.caption("Có thể dùng mã thành viên ở trên trong chế độ Bản ghi để truy tiếp về tệp gốc.")
            if not frame.empty:
                ui.download(frame, "bang-chung-truy-vet.csv")
