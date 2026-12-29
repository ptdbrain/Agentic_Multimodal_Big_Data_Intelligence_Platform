import pandas as pd
import plotly.express as px
import streamlit as st
from dashboard import ui
from dashboard.experience import group_repeated_reviews, purchase_status, search_frame, set_widgets
from dashboard.schedule_status import extract_hot_keywords
from dashboard.utils import load_catalog_data, load_reviews_data

ui.setup_page("Đánh giá", "Đọc nhận xét của khách và xem họ hay nhắc đến điều gì.", "reviews")
with ui.warehouse() as db:
    reviews, products = load_reviews_data(db=db), load_catalog_data(db=db)
if reviews.empty:
    ui.empty_state("Chưa có đánh giá", "Mở Nguồn dữ liệu ở thanh bên trái rồi chọn một loại dữ liệu khác.")
    st.stop()
ids = reviews["product_id"]
names = products.drop_duplicates("product_id").set_index("product_id")["product_name"] if len(products) else {}
reviews["product_name"] = ids.map(names).fillna(ids).astype(str)
shops = {key: ui.platform_name(key) for key in ids.unique()}
reviews["platform"] = ids.map({key: shop and shop.title() for key, shop in shops.items()})
choices = sorted(reviews["product_name"].unique())
# Another dataset has other products: drop a choice it does not hold
if st.session_state.get("reviews_product") not in [None, *choices]:
    st.session_state["reviews_product"] = None
total = len(reviews)
with ui.card("1"):
    product = st.selectbox(
        "Sản phẩm (gõ để tìm)", choices, index=None, placeholder="Tất cả sản phẩm", key="reviews_product"
    )
    if product:
        reviews = reviews.loc[reviews["product_name"].eq(product)]
    a, b, c = st.columns([2, 1.3, 0.65], vertical_alignment="bottom")
    query = a.text_input("Tìm đánh giá", placeholder="Ví dụ: pin, giao hàng", key="reviews_query")
    stars = b.multiselect(
        "Số sao", [1, 2, 3, 4, 5], format_func=lambda star: f"{star} ★", placeholder="Tất cả", key="reviews_stars"
    )
    c.button(
        "Xóa bộ lọc",
        on_click=set_widgets,
        kwargs={"reviews_product": None, "reviews_query": "", "reviews_stars": [], "reviews_topic": None},
        width="stretch",
    )
    texts = [
        text
        for name in ("review_title", "review_text")
        if name in reviews
        for text in reviews[name].dropna().astype(str)
    ]
    topics = [word for word, _ in extract_hot_keywords(texts, top_n=8)]
    if st.session_state.get("reviews_topic") not in [None, *topics]:
        st.session_state["reviews_topic"] = None
    topic = st.pills("Hay được nhắc đến", topics, key="reviews_topic")
st.caption(f"Đang xem đánh giá của: {product}" if product else "Đang xem đánh giá của tất cả sản phẩm.")
shown = search_frame(reviews, query, ["review_id", "product_id", "review_title", "review_text"])
if topic:
    shown = search_frame(shown, topic, ["review_title", "review_text"])
if stars:
    shown = shown.loc[pd.to_numeric(shown["rating"], errors="coerce").isin(stars)]
ratings = pd.to_numeric(shown.get("rating", pd.Series(dtype=float)), errors="coerce")
valid = ratings[ratings.between(1, 5)]
high = int(valid.ge(4).sum())
ui.metrics(
    [
        ("Đánh giá", ui.number(len(shown)), f"Trong tổng số {ui.number(total)}"),
        ("Điểm trung bình", ui.number(valid.mean(), 2) if len(valid) else "Chưa có dữ liệu", "Trên thang 5 sao"),
        (
            "Đánh giá 4–5 sao",
            ui.number(high),
            f"{ui.number(high / len(valid) * 100)}% số đánh giá" if len(valid) else None,
        ),
    ]
)
with ui.card("list"):
    title, export = st.columns([5, 1], vertical_alignment="center")
    title.subheader("Khách nói gì")
    if shown.empty:
        ui.empty_state("Không tìm thấy đánh giá", "Thử từ khác hoặc bấm Xóa bộ lọc.", "search_off")
    else:
        with export:
            ui.download(shown, "danh-gia.csv")
        st.caption("Các đánh giá giống hệt nhau của cùng một sản phẩm được gộp thành một dòng.")
        ui.table(
            group_repeated_reviews(shown),
            [
                *([] if product else ["product_name"]),
                "platform",
                "review_title",
                "review_text",
                "avg_rating",
                "repeat_count",
                "review_date",
            ],
            detail=["review_id"],
        )
left, right = st.columns([1.3, 1])
with left, ui.card("stars"):
    st.subheader("Số sao khách đã cho")
    if not valid.empty:
        counts = valid.value_counts().sort_index(ascending=False)
        st.markdown(
            "".join(
                ui.bar_row_html("star", f"{star:g} sao", ui.number(count), count / counts.max())
                for star, count in counts.items()
            ),
            unsafe_allow_html=True,
        )
    else:
        ui.empty_state("Chưa có điểm", "Các đánh giá này không kèm số sao.", "star")
with right, ui.card("verified"):
    st.subheader("Đã xác minh mua hàng")
    if "verified_purchase" in shown and not shown.empty:
        counts = shown["verified_purchase"].map(purchase_status).value_counts()
        st.markdown(
            "".join(
                ui.bar_row_html("verified_user", name, ui.number(count), count / len(shown))
                for name, count in counts.items()
            ),
            unsafe_allow_html=True,
        )
    else:
        ui.empty_state("Chưa có thông tin", "Nguồn dữ liệu không cho biết khách đã mua hàng hay chưa.", "info")
